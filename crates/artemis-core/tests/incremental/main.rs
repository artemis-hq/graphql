//! Incremental delivery (`@defer` / `@stream`) suites, run on both the fast
//! paths and forced onto the general incremental executor (`on_general`), plus
//! differential equivalence, validation, fast-path regressions, and sibling
//! null propagation.

use std::ops::Deref;

use artemis_core::incremental::__private::IncrementalPathProbe;
use artemis_core::{ExecutionRequest, Schema, StreamResult};

#[path = "../common/mod.rs"]
mod common;

mod equivalence;
mod fast_path_regressions;
mod harness;
mod null_propagation_siblings;
mod publisher_hooks;
mod random;
mod resolver_registry;
mod stream_items_states;
mod stream_timeout_states;
mod validation;

#[allow(clippy::result_large_err)]
pub(crate) async fn execute_incremental_with_mode<'s, S>(
    force_general: bool,
    schema: S,
    mut request: ExecutionRequest,
) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    if force_general {
        request.data.insert(IncrementalPathProbe::force_general());
    }
    artemis_core::execute_incremental(schema, request).await
}

#[allow(clippy::result_large_err)]
pub(crate) async fn subscribe_with_mode<'s, S>(
    force_general: bool,
    schema: S,
    mut request: ExecutionRequest,
) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    if force_general {
        request.data.insert(IncrementalPathProbe::force_general());
    }
    artemis_core::subscribe(schema, request).await
}

#[path = "."]
mod fast_path {
    pub(super) const FORCE_GENERAL: bool = false;

    pub(super) mod incremental_support {
        use std::ops::Deref;

        use artemis_core::{ExecutionRequest, Schema, StreamResult};

        #[allow(clippy::result_large_err)]
        pub(crate) async fn execute_incremental<'s, S>(
            schema: S,
            request: ExecutionRequest,
        ) -> StreamResult<'s>
        where
            S: Deref<Target = Schema> + Send + Sync + 's,
        {
            crate::execute_incremental_with_mode(super::FORCE_GENERAL, schema, request).await
        }

        #[allow(clippy::result_large_err)]
        pub(crate) async fn subscribe<'s, S>(
            schema: S,
            request: ExecutionRequest,
        ) -> StreamResult<'s>
        where
            S: Deref<Target = Schema> + Send + Sync + 's,
        {
            crate::subscribe_with_mode(super::FORCE_GENERAL, schema, request).await
        }
    }

    #[path = "defer.rs"]
    mod defer;
    #[path = "execute_handoff.rs"]
    mod execute_handoff;
    #[path = "states.rs"]
    mod states;
    #[path = "stream.rs"]
    mod stream;
}

/// The incremental suites again, with every fast path of the incremental
/// executor forced off (`IncrementalPathProbe::force_general`). Their payloads
/// are pinned, so passing both here and in `fast_path` shows both paths yield
/// identical payload sequences for every case.
#[allow(clippy::duplicate_mod)]
#[path = "."]
mod on_general {
    pub(super) const FORCE_GENERAL: bool = true;

    pub(super) mod incremental_support {
        use std::ops::Deref;

        use artemis_core::{ExecutionRequest, Schema, StreamResult};

        #[allow(clippy::result_large_err)]
        pub(crate) async fn execute_incremental<'s, S>(
            schema: S,
            request: ExecutionRequest,
        ) -> StreamResult<'s>
        where
            S: Deref<Target = Schema> + Send + Sync + 's,
        {
            crate::execute_incremental_with_mode(super::FORCE_GENERAL, schema, request).await
        }

        #[allow(clippy::result_large_err)]
        pub(crate) async fn subscribe<'s, S>(
            schema: S,
            request: ExecutionRequest,
        ) -> StreamResult<'s>
        where
            S: Deref<Target = Schema> + Send + Sync + 's,
        {
            crate::subscribe_with_mode(super::FORCE_GENERAL, schema, request).await
        }
    }

    #[path = "defer.rs"]
    mod defer;
    #[path = "execute_handoff.rs"]
    mod execute_handoff;
    #[path = "states.rs"]
    mod states;
    #[path = "stream.rs"]
    mod stream;
}
