//! What a field becomes: a resolver method or a struct field, and which
//! builder call the generated registration makes for it.
//!
//! This is the one place the generator decides it, and it mirrors what
//! `artemis-server` verifies at startup with its default
//! `Requirements` (root fields and fields with arguments need a
//! resolver, federation `@external` fields never do), so that generated
//! code always starts. The decision table is `spec/Classification.tla`,
//! checked against the real server by `tests/requirements.rs`.

use crate::config::FieldMode;

/// What the planner knows about a field when it classifies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FieldFacts {
    /// The parent is a root operation type (query, mutation or
    /// subscription).
    pub(crate) root: bool,
    /// The field declares arguments.
    pub(crate) args: bool,
    /// The field is a federation `@external` field of a federation
    /// subgraph (`model::Field::external`, which is only ever set in one).
    pub(crate) external: bool,
}

/// What a field becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldRole {
    /// A method of the type's resolver trait, registered with `resolver`
    /// (or `resolver_impl` when async).
    Method {
        /// Configured with `Config::resolver_async` (or
        /// `Config::list_stream_async`).
        is_async: bool,
        /// A list-stream resolver (`Config::list_stream`): the method
        /// returns a stream of the list's items, registered with
        /// `resolver` (or `list_stream_impl` when async).
        stream: bool,
    },
    /// A field of the type's struct, served by the default property
    /// resolver.
    Property {
        /// The field declares arguments and is not `@external`: the server
        /// requires a resolver for it unless it is declared with
        /// `ServerBuilder::property_field`, which `register_schema` does.
        default_resolver: bool,
    },
}

impl FieldRole {
    /// A struct field (not a resolver method)?
    pub(crate) const fn is_property(self) -> bool {
        matches!(self, Self::Property { .. })
    }
}

/// Classify a field: roots are always methods (`property` on a root is a
/// configuration error, reported by `validate_config`), then the
/// configured mode, then "no arguments, or `@external`" is a struct field.
/// A list-stream mode is always a method (on a field that is not a list,
/// or of the subscription root, it is a configuration error, reported by
/// `validate_config`).
pub(crate) const fn classify(facts: FieldFacts, mode: Option<FieldMode>) -> FieldRole {
    let method = FieldRole::Method {
        is_async: matches!(
            mode,
            Some(FieldMode::AsyncResolver | FieldMode::AsyncListStream)
        ),
        stream: matches!(
            mode,
            Some(FieldMode::ListStream | FieldMode::AsyncListStream)
        ),
    };
    if facts.root {
        return method;
    }
    match mode {
        Some(FieldMode::Property) => FieldRole::Property {
            default_resolver: facts.args && !facts.external,
        },
        None if !facts.args || facts.external => FieldRole::Property {
            default_resolver: false,
        },
        // Configured as a resolver or a list stream, or a field with
        // arguments.
        Some(
            FieldMode::Resolver
            | FieldMode::AsyncResolver
            | FieldMode::ListStream
            | FieldMode::AsyncListStream,
        )
        | None => method,
    }
}
