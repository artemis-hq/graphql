//! The explicit instrumentation pipeline of a built [`crate::Server`]: which
//! persisted-operations setters [`crate::ServerBuilder::build`] accepts, what
//! the assembled instrumentation list is made of, what the server says about
//! it, and which route a request takes through it.
//!
//! Before this module the pipeline was five values derived in three places
//! (`has_request_hooks`, `has_custom_instrumentations`,
//! `has_federated_tracing`, and the `persisted_operations` and
//! `document_cache` options), added by three pull requests, and
//! `Server::execute`, `execution_request` and
//! `Server::handles_persisted_requests` each reconstructed the case they
//! needed from them. `has_request_hooks` counted federated tracing as an
//! instrumentation that can resolve a request without `query` text (bug P-1
//! in `spec/README.md`). Whether an instrumentation can is now its own
//! answer, [`artemis_core::Instrumentation::supplies_documents`], recorded
//! here for the built-in persisted operations ([`PersistedHooks`]) and the
//! caller's ([`UserHooks`]): a `REQUEST`-phase hook that only observes, such
//! as OpenTelemetry's, no longer counts (bug P-3).
//!
//! The tables here are model-checked by `spec/Pipeline.tla` and pinned to it
//! row by row by the tests at the bottom of this file; change both together.

/// The persisted-operations setters as `build` sees them:
/// [`crate::ServerBuilder::persisted_operations`] (`explicit`),
/// [`crate::ServerBuilder::trusted_operations`] and
/// [`crate::ServerBuilder::apq`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrustedSetting {
    None,
    /// [`artemis_core::TrustedOperationsConfig::allow_list`] (and `_store`).
    AllowList,
    /// [`artemis_core::TrustedOperationsConfig::permissive`] (and `_store`).
    Permissive,
}

/// What `build` installs for persisted operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PersistedDecision {
    Off,
    /// The caller's own `PersistedOperations` instance.
    Explicit,
    Trusted,
    Apq,
    /// A permissive trusted store with APQ fallback.
    TrustedAndApq,
    /// `persisted_operations` together with `trusted_operations` or
    /// `apq`: `INVALID_PERSISTED_OPERATIONS`.
    RejectExplicitCombined,
    /// An allow-list with APQ: `INVALID_PERSISTED_OPERATIONS`.
    RejectAllowListWithApq,
}

/// Decide the persisted-operations configuration (`DecidePersisted` in
/// `spec/Pipeline.tla`).
pub(crate) const fn decide_persisted(
    explicit: bool,
    trusted: TrustedSetting,
    apq: bool,
) -> PersistedDecision {
    match (explicit, trusted, apq) {
        (true, TrustedSetting::None, false) => PersistedDecision::Explicit,
        (true, _, _) => PersistedDecision::RejectExplicitCombined,
        (false, TrustedSetting::AllowList, true) => PersistedDecision::RejectAllowListWithApq,
        (false, TrustedSetting::Permissive, true) => PersistedDecision::TrustedAndApq,
        (false, TrustedSetting::AllowList | TrustedSetting::Permissive, false) => {
            PersistedDecision::Trusted
        }
        (false, TrustedSetting::None, true) => PersistedDecision::Apq,
        (false, TrustedSetting::None, false) => PersistedDecision::Off,
    }
}

/// What the installed built-in persisted operations do with a request
/// without `query` text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PersistedHooks {
    /// None installed.
    Off,
    /// Installed, and they answer it without supplying a document
    /// ([`artemis_core::PersistedOperations::apq_not_supported`]:
    /// `supplies_documents()` is `false`).
    Answering,
    /// Installed, and they resolve hashes or ids (APQ or a trusted store:
    /// `supplies_documents()` is `true`).
    Supplying,
}

impl PersistedHooks {
    /// What `instance` does (`None`: not installed).
    pub(crate) fn of(instance: Option<&artemis_core::PersistedOperations>) -> Self {
        use artemis_core::Instrumentation as _;
        match instance {
            None => Self::Off,
            Some(p) if p.supplies_documents() => Self::Supplying,
            Some(_) => Self::Answering,
        }
    }

    const fn installed(self) -> bool {
        !matches!(self, Self::Off)
    }
}

/// What the instrumentations the caller installed
/// ([`crate::ServerBuilder::outer_instrumentation`] and
/// [`crate::ServerBuilder::instrumentation`])
/// do with a request without `query` text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UserHooks {
    None,
    /// At least one, none supplying documents: they observe (with any
    /// phases, a `REQUEST` hook included, such as OpenTelemetry's).
    Observing,
    /// At least one whose `supplies_documents()` is `true`: it may resolve a
    /// request without `query` text (`RequestContext::set_query`) or answer
    /// it.
    Supplying,
}

impl UserHooks {
    /// What `outer` and `inner` (the caller's instrumentations) do.
    pub(crate) fn of(
        outer: &[std::sync::Arc<dyn artemis_core::Instrumentation>],
        inner: &[std::sync::Arc<dyn artemis_core::Instrumentation>],
    ) -> Self {
        if outer.is_empty() && inner.is_empty() {
            Self::None
        } else if outer
            .iter()
            .chain(inner.iter())
            .any(|i| i.supplies_documents())
        {
            Self::Supplying
        } else {
            Self::Observing
        }
    }
}

/// The assembled instrumentation list, outermost first: outer caller
/// instrumentations, federated tracing, persisted operations, the document
/// cache, then inner caller instrumentations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pipeline {
    /// Nothing installed: `artemis-core`'s uninstrumented path.
    Bare,
    /// Only the built-in document cache.
    Cached,
    /// Built-in persisted operations (and possibly the document cache),
    /// nothing else: `Server::execute` resolves persisted requests before
    /// the instrumentation chain (the fast path), since no other hook would
    /// observe the request. `supplies`: they resolve hashes or ids
    /// ([`PersistedHooks::Supplying`]).
    Persisted { supplies: bool },
    /// Federated tracing or the caller's instrumentations (with any of the
    /// built-ins): every request runs the whole chain.
    Instrumented {
        persisted: PersistedHooks,
        tracing: bool,
        user: UserHooks,
    },
}

/// Which instrumentations `build` installs (`Assemble` in
/// `spec/Pipeline.tla`).
pub(crate) const fn assemble(
    tracing: bool,
    persisted: PersistedHooks,
    cache: bool,
    user: UserHooks,
) -> Pipeline {
    if tracing || !matches!(user, UserHooks::None) {
        Pipeline::Instrumented {
            persisted,
            tracing,
            user,
        }
    } else if persisted.installed() {
        Pipeline::Persisted {
            supplies: matches!(persisted, PersistedHooks::Supplying),
        }
    } else if cache {
        Pipeline::Cached
    } else {
        Pipeline::Bare
    }
}

/// The route [`crate::Server::execute`] starts a request on.
/// [`crate::Server::subscribe`] and [`crate::Server::execute_incremental`]
/// always take [`Route::Full`]: the full route is the reference the fast
/// path must agree with, so they lose only its speed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    /// Ask the persisted operations first (`__resolve_for_server`): answer,
    /// execute a validated document or a plain query with only the built-ins
    /// it needs, or fall back to [`Route::Full`].
    Resolve,
    /// The whole instrumentation list.
    Full,
}

impl Pipeline {
    /// The route `Server::execute` starts a request on (`RouteOf` in
    /// `spec/Pipeline.tla`).
    #[inline]
    pub(crate) const fn execute_route(self) -> Route {
        match self {
            Self::Persisted { .. } => Route::Resolve,
            Self::Bare | Self::Cached | Self::Instrumented { .. } => Route::Full,
        }
    }

    /// Some installed instrumentation supplies documents
    /// (`Instrumentation::supplies_documents`): the built-in persisted
    /// operations when they resolve hashes or ids, or a caller's
    /// instrumentation that says it does. Federated tracing and the document
    /// cache never do, so this is the same answer as asking every installed
    /// instrumentation (`build_installs_the_pipeline_it_records`).
    #[inline]
    pub(crate) const fn handles_persisted_requests(self) -> bool {
        match self {
            Self::Persisted { supplies } => supplies,
            Self::Instrumented {
                persisted, user, ..
            } => {
                matches!(persisted, PersistedHooks::Supplying)
                    || matches!(user, UserHooks::Supplying)
            }
            Self::Bare | Self::Cached => false,
        }
    }

    /// Federated tracing is installed.
    #[inline]
    pub(crate) const fn has_federated_tracing(self) -> bool {
        matches!(self, Self::Instrumented { tracing: true, .. })
    }
}
