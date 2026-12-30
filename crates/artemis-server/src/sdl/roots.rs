//! Explicit root-operation state machine for [`super::SchemaIndex`]
//! (`spec/SdlIndex.tla`).

use artemis_parser as ast;

use super::{Kind, StrSpan};

/// Root operation kinds handled by [`RootState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Root {
    Query,
    Mutation,
    Subscription,
}

impl Root {
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn from_ast(op: ast::OperationType) -> Self {
        match op {
            ast::OperationType::Query => Self::Query,
            ast::OperationType::Mutation => Self::Mutation,
            ast::OperationType::Subscription => Self::Subscription,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Query => 0,
            Self::Mutation => 1,
            Self::Subscription => 2,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn default_name(self) -> &'static str {
        match self {
            Self::Query => "Query",
            Self::Mutation => "Mutation",
            Self::Subscription => "Subscription",
        }
    }
}

const ALL_ROOTS: [Root; 3] = [Root::Query, Root::Mutation, Root::Subscription];

/// Resolution of a single explicitly declared root type name against the
/// indexed type table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrimaryRootSlot {
    /// Bound to a defined `Kind::Object` type at `types[idx]`.
    Valid(usize),
    /// Explicitly declared, but no type with that name exists in the schema.
    Missing(StrSpan),
    /// Explicitly declared, but the named type is not an object type.
    NotObject { name: StrSpan, kind: Kind },
}

/// The resolved state of a single root operation slot (`query`, `mutation`, or
/// `subscription`) after [`super::SchemaIndex`] finishes indexing
/// (`spec/SdlIndex.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum RootSlot {
    /// No root type was declared (and no implicit default `Kind::Object` type applies).
    #[default]
    Unset,
    /// Bound to a defined `Kind::Object` type at `types[idx]`.
    Valid(usize),
    /// Explicitly declared in `schema { ... }` or `extend schema { ... }`, but
    /// no type with that name exists in the schema.
    Missing(StrSpan),
    /// Explicitly declared in `schema { ... }` or `extend schema { ... }`, but
    /// the named type is not an object type.
    NotObject { name: StrSpan, kind: Kind },
    /// Explicitly declared more than once for the same operation. Keeps the
    /// first-wins binding's resolution (`first`, matching `artemis-core`, with
    /// `schema { ... }` taking precedence over `extend schema { ... }`) plus
    /// the first conflicting duplicate binding name (`duplicate`).
    Duplicate {
        first: PrimaryRootSlot,
        duplicate: StrSpan,
    },
}

/// Borrowed view of the winning (first-wins) target of a declared root slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrimaryRoot<'a> {
    /// Valid root object type name (indexed with `Kind::Object`).
    Valid(&'a str),
    /// Explicitly bound to `name`, which is not defined in the schema.
    Missing(&'a str),
    /// Explicitly bound to `name`, which exists with non-object `kind`.
    NotObject { name: &'a str, kind: Kind },
}

/// Borrowed view of a resolved root operation slot on [`super::SchemaIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvedRoot<'a> {
    /// No root type exists for this operation.
    Unset,
    /// Valid root object type name (indexed with `Kind::Object`).
    Valid(&'a str),
    /// Explicitly bound to `name`, which is not defined in the schema.
    Missing(&'a str),
    /// Explicitly bound to `name`, which exists with non-object `kind`.
    NotObject { name: &'a str, kind: Kind },
    /// Operation was declared more than once; `first` is the first-wins target
    /// (matching `artemis-core`) and `duplicate` is the first conflicting
    /// binding name.
    Duplicate {
        first: PrimaryRoot<'a>,
        duplicate: &'a str,
    },
}

/// Per-operation binding slot while [`RootState`] is [`RootState::Implicit`]:
/// no `schema { ... }` definition has been seen yet, so only `extend schema`
/// bindings can exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ExtRoot {
    #[default]
    Unbound,
    Bound(StrSpan),
    Duplicate {
        first: StrSpan,
        duplicate: StrSpan,
    },
}

impl ExtRoot {
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn into_explicit(self) -> ExplicitRoot {
        match self {
            Self::Unbound => ExplicitRoot::Unbound,
            Self::Bound(span) => ExplicitRoot::FromExt(span),
            Self::Duplicate { first, duplicate } => {
                ExplicitRoot::DuplicateFromExt { first, duplicate }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_ext(self, span: StrSpan) -> Self {
        match self {
            Self::Unbound => Self::Bound(span),
            Self::Bound(first) => Self::Duplicate {
                first,
                duplicate: span,
            },
            Self::Duplicate { first, duplicate } => Self::Duplicate { first, duplicate },
        }
    }
}

/// Per-operation binding slot while [`RootState`] is [`RootState::Explicit`].
/// `schema { ... }` bindings always win over `extend schema { ... }` bindings
/// regardless of document order (matching `artemis-core`'s ingestion pass
/// followed by schema-extension application), and first binding wins within
/// each source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ExplicitRoot {
    #[default]
    Unbound,
    FromSchema(StrSpan),
    FromExt(StrSpan),
    DuplicateFromSchema {
        first: StrSpan,
        duplicate: StrSpan,
    },
    DuplicateFromExt {
        first: StrSpan,
        duplicate: StrSpan,
    },
}

impl ExplicitRoot {
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_schema(self, span: StrSpan) -> Self {
        match self {
            Self::Unbound => Self::FromSchema(span),
            Self::FromSchema(first) => Self::DuplicateFromSchema {
                first,
                duplicate: span,
            },
            Self::FromExt(ext_first)
            | Self::DuplicateFromExt {
                first: ext_first,
                duplicate: _,
            } => Self::DuplicateFromSchema {
                first: span,
                duplicate: ext_first,
            },
            Self::DuplicateFromSchema { first, duplicate } => {
                Self::DuplicateFromSchema { first, duplicate }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_ext(self, span: StrSpan) -> Self {
        match self {
            Self::Unbound => Self::FromExt(span),
            Self::FromSchema(first) => Self::DuplicateFromSchema {
                first,
                duplicate: span,
            },
            Self::FromExt(first) => Self::DuplicateFromExt {
                first,
                duplicate: span,
            },
            Self::DuplicateFromSchema { first, duplicate } => {
                Self::DuplicateFromSchema { first, duplicate }
            }
            Self::DuplicateFromExt { first, duplicate } => {
                Self::DuplicateFromExt { first, duplicate }
            }
        }
    }
}

/// Root-operation bindings collected during [`super::SchemaIndex`] construction
/// (`spec/SdlIndex.tla`). [`finish`](Self::finish) consumes the state and
/// returns the resolved [`RootSlot`]s, so an event after resolution does not
/// compile.
///
/// - [`Implicit`](Self::Implicit): no `schema { ... }` definition has been
///   seen yet. `extend schema { op: T }` records explicit bindings (first-wins,
///   tracking duplicates) while keeping default names (`Query`, `Mutation`,
///   `Subscription`) eligible for any unbound operation.
/// - [`Explicit`](Self::Explicit): a `schema { ... }` definition was seen;
///   only explicitly declared root operations (from `schema` or
///   `extend schema`, with `schema` taking precedence over `extend schema` and
///   first-wins within each) are resolved, never implicit default names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootState {
    Implicit { declared: [ExtRoot; 3] },
    Explicit { declared: [ExplicitRoot; 3] },
}

/// Events that advance [`RootState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootEvent {
    /// A `schema { ... }` definition was encountered.
    SchemaDef,
    /// A `schema { op: T }` root binding.
    BindSchema(Root, StrSpan),
    /// An `extend schema { op: T }` root binding.
    BindExt(Root, StrSpan),
}

/// Classification of a candidate root type name during [`RootState::finish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootLookup {
    /// Defined as `Kind::Object` at `types[idx]`.
    Object(usize),
    /// Defined with a non-object `Kind` (or a GraphQL built-in scalar).
    NonObject(Kind),
    /// Not defined in the SDL.
    Missing,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_primary_slot(span: StrSpan, lookup: &impl Fn(StrSpan) -> RootLookup) -> PrimaryRootSlot {
    match lookup(span) {
        RootLookup::Object(idx) => PrimaryRootSlot::Valid(idx),
        RootLookup::NonObject(kind) => PrimaryRootSlot::NotObject { name: span, kind },
        RootLookup::Missing => PrimaryRootSlot::Missing(span),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_declared_slot(span: StrSpan, lookup: &impl Fn(StrSpan) -> RootLookup) -> RootSlot {
    match resolve_primary_slot(span, lookup) {
        PrimaryRootSlot::Valid(idx) => RootSlot::Valid(idx),
        PrimaryRootSlot::NotObject { name, kind } => RootSlot::NotObject { name, kind },
        PrimaryRootSlot::Missing(name) => RootSlot::Missing(name),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_default_slot(root: Root, lookup: &impl Fn(&str) -> RootLookup) -> RootSlot {
    match lookup(root.default_name()) {
        RootLookup::Object(idx) => RootSlot::Valid(idx),
        RootLookup::NonObject(_) | RootLookup::Missing => RootSlot::Unset,
    }
}

impl RootState {
    pub(crate) const fn new() -> Self {
        Self::Implicit {
            declared: [ExtRoot::Unbound; 3],
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn transition(self, event: RootEvent) -> Self {
        match self {
            Self::Implicit { mut declared } => match event {
                RootEvent::SchemaDef => Self::Explicit {
                    declared: declared.map(ExtRoot::into_explicit),
                },
                RootEvent::BindSchema(root, name) => {
                    let mut explicit = declared.map(ExtRoot::into_explicit);
                    let idx = root.index();
                    explicit[idx] = explicit[idx].bind_schema(name);
                    Self::Explicit { declared: explicit }
                }
                RootEvent::BindExt(root, name) => {
                    let idx = root.index();
                    declared[idx] = declared[idx].bind_ext(name);
                    Self::Implicit { declared }
                }
            },
            Self::Explicit { mut declared } => match event {
                RootEvent::SchemaDef => Self::Explicit { declared },
                RootEvent::BindSchema(root, name) => {
                    let idx = root.index();
                    declared[idx] = declared[idx].bind_schema(name);
                    Self::Explicit { declared }
                }
                RootEvent::BindExt(root, name) => {
                    let idx = root.index();
                    declared[idx] = declared[idx].bind_ext(name);
                    Self::Explicit { declared }
                }
            },
        }
    }

    /// End of all documents: resolve explicit bindings against the indexed
    /// types (existence and `Kind::Object`, preserving first-wins on
    /// duplicates) and, when `Implicit`, fill unbound slots from default-named
    /// `Kind::Object` types.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn finish(
        self,
        resolve_span: impl Fn(StrSpan) -> RootLookup,
        resolve_default: impl Fn(&str) -> RootLookup,
    ) -> [RootSlot; 3] {
        match self {
            Self::Implicit { declared } => ALL_ROOTS.map(|root| match declared[root.index()] {
                ExtRoot::Unbound => resolve_default_slot(root, &resolve_default),
                ExtRoot::Bound(span) => resolve_declared_slot(span, &resolve_span),
                ExtRoot::Duplicate { first, duplicate } => RootSlot::Duplicate {
                    first: resolve_primary_slot(first, &resolve_span),
                    duplicate,
                },
            }),
            Self::Explicit { declared } => ALL_ROOTS.map(|root| match declared[root.index()] {
                ExplicitRoot::Unbound => RootSlot::Unset,
                ExplicitRoot::FromSchema(span) | ExplicitRoot::FromExt(span) => {
                    resolve_declared_slot(span, &resolve_span)
                }
                ExplicitRoot::DuplicateFromSchema { first, duplicate }
                | ExplicitRoot::DuplicateFromExt { first, duplicate } => RootSlot::Duplicate {
                    first: resolve_primary_slot(first, &resolve_span),
                    duplicate,
                },
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S_SCHEMA_A: StrSpan = StrSpan { start: 0, len: 1 };
    const S_SCHEMA_B: StrSpan = StrSpan { start: 1, len: 1 };
    const S_EXT_A: StrSpan = StrSpan { start: 2, len: 7 };
    const S_EXT_B: StrSpan = StrSpan { start: 9, len: 5 };
    const S_GHOST: StrSpan = StrSpan { start: 19, len: 8 };

    fn apply(events: &[RootEvent]) -> RootState {
        events
            .iter()
            .copied()
            .fold(RootState::new(), RootState::transition)
    }

    /// Implicit state with `root` in `slot` and the other roots unbound.
    fn implicit(root: Root, slot: ExtRoot) -> RootState {
        let mut declared = [ExtRoot::Unbound; 3];
        declared[root.index()] = slot;
        RootState::Implicit { declared }
    }

    fn explicit(root: Root, slot: ExplicitRoot) -> RootState {
        let mut declared = [ExplicitRoot::Unbound; 3];
        declared[root.index()] = slot;
        RootState::Explicit { declared }
    }

    /// Pins every `(slot, event)` pair of [`RootState::transition`] against
    /// `spec/SdlIndex.tla`: 3 implicit and 5 explicit slot states, each under
    /// `SchemaDef`, `BindSchema`, and `BindExt`. Events after `finish` do not
    /// compile because `finish` consumes `self`.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn root_state_transition_table_agrees_with_model() {
        use ExplicitRoot as X;
        use ExtRoot as E;

        let next = StrSpan { start: 30, len: 3 };
        // slot -> (after `SchemaDef`, after `BindSchema(next)`, after `BindExt(next)`)
        let implicit_table = [
            (E::Unbound, X::Unbound, X::FromSchema(next), E::Bound(next)),
            (
                E::Bound(S_EXT_A),
                X::FromExt(S_EXT_A),
                // The schema binding takes precedence over the earlier extension.
                X::DuplicateFromSchema {
                    first: next,
                    duplicate: S_EXT_A,
                },
                E::Duplicate {
                    first: S_EXT_A,
                    duplicate: next,
                },
            ),
            (
                E::Duplicate {
                    first: S_EXT_A,
                    duplicate: S_EXT_B,
                },
                X::DuplicateFromExt {
                    first: S_EXT_A,
                    duplicate: S_EXT_B,
                },
                X::DuplicateFromSchema {
                    first: next,
                    duplicate: S_EXT_A,
                },
                // Absorbing: a third binding changes nothing.
                E::Duplicate {
                    first: S_EXT_A,
                    duplicate: S_EXT_B,
                },
            ),
        ];
        // slot -> (after `BindSchema(next)`, after `BindExt(next)`); `SchemaDef`
        // is idempotent in every explicit state.
        let schema_dup = X::DuplicateFromSchema {
            first: S_SCHEMA_A,
            duplicate: S_SCHEMA_B,
        };
        let ext_dup = X::DuplicateFromExt {
            first: S_EXT_A,
            duplicate: S_EXT_B,
        };
        let explicit_table = [
            (X::Unbound, X::FromSchema(next), X::FromExt(next)),
            (
                X::FromSchema(S_SCHEMA_A),
                X::DuplicateFromSchema {
                    first: S_SCHEMA_A,
                    duplicate: next,
                },
                X::DuplicateFromSchema {
                    first: S_SCHEMA_A,
                    duplicate: next,
                },
            ),
            (
                X::FromExt(S_EXT_A),
                X::DuplicateFromSchema {
                    first: next,
                    duplicate: S_EXT_A,
                },
                X::DuplicateFromExt {
                    first: S_EXT_A,
                    duplicate: next,
                },
            ),
            (schema_dup, schema_dup, schema_dup),
            (
                ext_dup,
                X::DuplicateFromSchema {
                    first: next,
                    duplicate: S_EXT_A,
                },
                ext_dup,
            ),
        ];

        for root in ALL_ROOTS {
            assert_eq!(RootState::new(), implicit(root, E::Unbound));
            for (slot, on_def, on_schema, on_ext) in implicit_table {
                let state = implicit(root, slot);
                assert_eq!(
                    state.transition(RootEvent::SchemaDef),
                    explicit(root, on_def),
                    "{root:?} {slot:?} + SchemaDef"
                );
                assert_eq!(
                    state.transition(RootEvent::BindSchema(root, next)),
                    explicit(root, on_schema),
                    "{root:?} {slot:?} + BindSchema"
                );
                assert_eq!(
                    state.transition(RootEvent::BindExt(root, next)),
                    implicit(root, on_ext),
                    "{root:?} {slot:?} + BindExt"
                );
            }
            for (slot, on_schema, on_ext) in explicit_table {
                let state = explicit(root, slot);
                assert_eq!(
                    state.transition(RootEvent::SchemaDef),
                    state,
                    "{root:?} {slot:?} + SchemaDef"
                );
                assert_eq!(
                    state.transition(RootEvent::BindSchema(root, next)),
                    explicit(root, on_schema),
                    "{root:?} {slot:?} + BindSchema"
                );
                assert_eq!(
                    state.transition(RootEvent::BindExt(root, next)),
                    explicit(root, on_ext),
                    "{root:?} {slot:?} + BindExt"
                );
            }
        }
    }

    #[test]
    fn root_state_finish_resolves_defaults_explicit_and_missing() {
        let by_span = |span: StrSpan| match span {
            S_EXT_A => RootLookup::Object(2),
            S_SCHEMA_A => RootLookup::Object(3),
            _ => RootLookup::Missing,
        };
        let by_default = |name: &str| match name {
            "Query" => RootLookup::Object(0),
            "Mutation" => RootLookup::Object(1),
            "Subscription" => RootLookup::NonObject(Kind::Enum),
            _ => RootLookup::Missing,
        };
        let imp_bound = apply(&[RootEvent::BindExt(Root::Mutation, S_EXT_A)]);
        let imp_dup = imp_bound.transition(RootEvent::BindExt(Root::Mutation, S_EXT_B));
        let dup_slot = RootSlot::Duplicate {
            first: PrimaryRootSlot::Valid(2),
            duplicate: S_EXT_B,
        };

        // Implicit: unbound slots fall back to default-named object types.
        assert_eq!(
            imp_bound.finish(by_span, by_default),
            [RootSlot::Valid(0), RootSlot::Valid(2), RootSlot::Unset]
        );
        assert_eq!(
            imp_dup.finish(by_span, by_default),
            [RootSlot::Valid(0), dup_slot, RootSlot::Unset]
        );
        assert_eq!(
            apply(&[RootEvent::BindExt(Root::Subscription, S_GHOST)])
                .finish(by_span, |_| RootLookup::Missing),
            [RootSlot::Unset, RootSlot::Unset, RootSlot::Missing(S_GHOST)]
        );

        // Explicit: default names are never bound.
        assert_eq!(
            imp_bound
                .transition(RootEvent::SchemaDef)
                .finish(by_span, by_default),
            [RootSlot::Unset, RootSlot::Valid(2), RootSlot::Unset]
        );
        assert_eq!(
            imp_dup
                .transition(RootEvent::SchemaDef)
                .finish(by_span, by_default),
            [RootSlot::Unset, dup_slot, RootSlot::Unset]
        );
        assert_eq!(
            apply(&[
                RootEvent::BindSchema(Root::Query, S_SCHEMA_A),
                RootEvent::BindSchema(Root::Query, S_SCHEMA_B),
            ])
            .finish(by_span, by_default),
            [
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Valid(3),
                    duplicate: S_SCHEMA_B,
                },
                RootSlot::Unset,
                RootSlot::Unset,
            ]
        );
        assert_eq!(
            apply(&[
                RootEvent::BindSchema(Root::Query, S_GHOST),
                RootEvent::BindExt(Root::Query, S_SCHEMA_A),
            ])
            .finish(by_span, |_| RootLookup::Missing),
            [
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Missing(S_GHOST),
                    duplicate: S_SCHEMA_A,
                },
                RootSlot::Unset,
                RootSlot::Unset,
            ]
        );
    }

    #[test]
    fn root_state_classifies_every_non_object_kind() {
        let s_bad = StrSpan { start: 0, len: 4 };
        for kind in [
            Kind::Interface,
            Kind::Union,
            Kind::Scalar,
            Kind::Enum,
            Kind::InputObject,
        ] {
            assert_eq!(
                RootState::new().finish(
                    |_| RootLookup::Missing,
                    |name| if name == "Query" {
                        RootLookup::NonObject(kind)
                    } else {
                        RootLookup::Missing
                    },
                ),
                [RootSlot::Unset; 3],
                "default Query with kind {kind:?} should stay Unset"
            );
            assert_eq!(
                apply(&[RootEvent::BindSchema(Root::Query, s_bad)]).finish(
                    |span| if span == s_bad {
                        RootLookup::NonObject(kind)
                    } else {
                        RootLookup::Missing
                    },
                    |_| RootLookup::Missing,
                ),
                [
                    RootSlot::NotObject { name: s_bad, kind },
                    RootSlot::Unset,
                    RootSlot::Unset,
                ],
                "explicit BadQ with kind {kind:?} should be NotObject"
            );
        }
    }
}
