//! The explicit lifecycle of [`crate::ServerBuilder::build`]: how much of the
//! schema the build knows at each step, which decides which startup checks
//! can run without reporting noise.
//!
//! The tables here are model-checked by `spec/Build.tla`; no unit test
//! compares them to it row by row, so change both together.

use crate::builder::FederationMode;

/// What the SDL index says about federation markers (a federation `@link`
/// under any link-directive name, `@key`, `@extends`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Detection {
    /// A marker was found (in a complete or a partial schema: a marker in
    /// the sources that parsed is in the whole schema too).
    Detected,
    /// Every source parsed and none has a marker.
    NotDetected,
    /// Some source did not load or parse and the others have no marker:
    /// the missing one may have one.
    Unknown,
}

/// Whether the schema is a federation subgraph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Federation {
    On,
    Off,
    /// [`FederationMode::Auto`] over an incomplete schema.
    Unknown,
}

/// Decide federation from the mode and what the index detected.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn decide_federation(mode: FederationMode, detection: Detection) -> Federation {
    match mode {
        FederationMode::Enabled => match detection {
            Detection::Detected | Detection::NotDetected | Detection::Unknown => Federation::On,
        },
        FederationMode::Off => match detection {
            Detection::Detected | Detection::NotDetected | Detection::Unknown => Federation::Off,
        },
        FederationMode::Auto => match detection {
            Detection::Detected => Federation::On,
            Detection::NotDetected => Federation::Off,
            Detection::Unknown => Federation::Unknown,
        },
    }
}

/// Where a build is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Sources are being read and parsed.
    Loading,
    /// A source could not be read or parsed, or none was added: checks that
    /// depend on the schema's contents are skipped (they would run against
    /// a partial schema). Terminal.
    Incomplete(Federation),
    /// Every source parsed; a plain schema, not built yet.
    Plain,
    /// Every source parsed; a subgraph, the federation transform not run yet.
    Subgraph,
    /// The federation transform succeeded: entity metadata is known.
    Linked,
    /// The federation transform failed: the schema cannot be built and its
    /// federation directives are unknown. Terminal.
    Unlinked,
    /// The executable schema was built. Terminal.
    Built { federated: bool },
    /// The schema was rejected by `artemis-core` / `artemis-federation`.
    /// Terminal.
    Rejected { federated: bool },
}

/// What a build step observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BuildEvent {
    /// Every source was read and parsed (`federated`: the decision).
    SourcesParsed {
        federated: bool,
    },
    /// A source was unreadable or had a syntax error, or none was added.
    SourcesIncomplete(Federation),
    /// A pre-transformed [`artemis_federation::TransformedSubgraph`] was supplied
    /// without conflicting SDL sources or [`FederationMode::Off`].
    PreTransformed,
    TransformSucceeded,
    TransformFailed,
    SchemaBuilt,
    SchemaRejected,
}

/// The build's transition table. `None` for pairs that cannot happen (the
/// build never sends them; it panics if it does).
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn transition(stage: Stage, event: BuildEvent) -> Option<Stage> {
    use BuildEvent as E;
    use Stage as S;
    Some(match stage {
        S::Loading => match event {
            E::SourcesParsed { federated: false } => S::Plain,
            E::SourcesParsed { federated: true } => S::Subgraph,
            E::SourcesIncomplete(f) => S::Incomplete(f),
            E::PreTransformed => S::Linked,
            E::TransformSucceeded | E::TransformFailed | E::SchemaBuilt | E::SchemaRejected => {
                return None;
            }
        },
        S::Subgraph => match event {
            E::TransformSucceeded => S::Linked,
            E::TransformFailed => S::Unlinked,
            E::SourcesParsed { .. }
            | E::SourcesIncomplete(_)
            | E::PreTransformed
            | E::SchemaBuilt
            | E::SchemaRejected => return None,
        },
        S::Plain => match event {
            E::SchemaBuilt => S::Built { federated: false },
            E::SchemaRejected => S::Rejected { federated: false },
            E::SourcesParsed { .. }
            | E::SourcesIncomplete(_)
            | E::PreTransformed
            | E::TransformSucceeded
            | E::TransformFailed => return None,
        },
        S::Linked => match event {
            E::SchemaBuilt => S::Built { federated: true },
            E::SchemaRejected => S::Rejected { federated: true },
            E::SourcesParsed { .. }
            | E::SourcesIncomplete(_)
            | E::PreTransformed
            | E::TransformSucceeded
            | E::TransformFailed => return None,
        },
        S::Incomplete(_) | S::Unlinked | S::Built { .. } | S::Rejected { .. } => match event {
            E::SourcesParsed { .. }
            | E::SourcesIncomplete(_)
            | E::PreTransformed
            | E::TransformSucceeded
            | E::TransformFailed
            | E::SchemaBuilt
            | E::SchemaRejected => return None,
        },
    })
}

/// What a wiring's directive name is checked against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectiveKnowledge {
    /// The built schema's directives (and the index's definitions).
    Schema,
    /// The schema did not build, but it is a plain schema whose directives
    /// are the index's definitions plus the built-in ones (including
    /// `@defer` and `@stream` when `incremental_delivery` is enabled).
    Declared,
    /// Unknown (incomplete SDL, or a subgraph that did not build, whose
    /// federation and linked directives are not known): not checked.
    Unknown,
}

impl Stage {
    /// Whether the schema is a federation subgraph.
    pub(crate) const fn federation(self) -> Federation {
        match self {
            Self::Loading => Federation::Unknown,
            Self::Incomplete(f) => f,
            Self::Plain
            | Self::Built { federated: false }
            | Self::Rejected { federated: false } => Federation::Off,
            Self::Subgraph
            | Self::Linked
            | Self::Unlinked
            | Self::Built { federated: true }
            | Self::Rejected { federated: true } => Federation::On,
        }
    }

    /// `true` once every source parsed: registrations are checked against
    /// the index (unknown types and fields, required resolvers, scalars).
    pub(crate) const fn index_complete(self) -> bool {
        !matches!(self, Self::Loading | Self::Incomplete(_))
    }

    /// `true` when federation entity metadata is known, so entity
    /// registrations are checked against it.
    pub(crate) const fn entities_known(self) -> bool {
        matches!(
            self,
            Self::Linked | Self::Built { federated: true } | Self::Rejected { federated: true }
        )
    }

    /// `true` in the stages that build the executable schema next.
    pub(crate) const fn builds_schema(self) -> bool {
        matches!(self, Self::Plain | Self::Linked)
    }

    /// What directive wirings are checked against.
    pub(crate) const fn directives(self) -> DirectiveKnowledge {
        match self {
            Self::Built { .. } => DirectiveKnowledge::Schema,
            Self::Plain | Self::Rejected { federated: false } => DirectiveKnowledge::Declared,
            Self::Loading
            | Self::Incomplete(_)
            | Self::Subgraph
            | Self::Linked
            | Self::Unlinked
            | Self::Rejected { federated: true } => DirectiveKnowledge::Unknown,
        }
    }
}

/// The directives every `artemis-core` schema declares.
pub(crate) const BUILTIN_DIRECTIVES: [&str; 5] =
    ["include", "skip", "deprecated", "specifiedBy", "oneOf"];

/// Directives declared by `artemis-core` when `incremental_delivery(true)` is
/// enabled: the five standard built-ins plus `@defer` and `@stream`.
pub(crate) const BUILTIN_DIRECTIVES_INCREMENTAL: [&str; 7] = [
    "include",
    "skip",
    "deprecated",
    "specifiedBy",
    "oneOf",
    "defer",
    "stream",
];

/// All built-in directives declared by `artemis-core` for the given
/// `incremental_delivery` setting.
pub(crate) const fn builtin_directives(incremental_delivery: bool) -> &'static [&'static str] {
    if incremental_delivery {
        &BUILTIN_DIRECTIVES_INCREMENTAL
    } else {
        &BUILTIN_DIRECTIVES
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use artemis_core::SchemaBuilder;

    use super::*;

    /// Pins `builtin_directives(false)` and `builtin_directives(true)` against
    /// the real built-in directives declared by `artemis-core`.
    #[test]
    fn builtin_directives_match_core() {
        for incremental in [false, true] {
            let schema = SchemaBuilder::new()
                .add_sdl("type Query { ok: Boolean }")
                .incremental_delivery(incremental)
                .build()
                .expect("minimal schema builds");
            let from_core: BTreeSet<&str> =
                schema.directives().keys().map(String::as_str).collect();
            let from_server: BTreeSet<&str> =
                builtin_directives(incremental).iter().copied().collect();
            assert_eq!(
                from_server, from_core,
                "builtin_directives({incremental}) drifted from artemis-core"
            );
        }
    }
}
