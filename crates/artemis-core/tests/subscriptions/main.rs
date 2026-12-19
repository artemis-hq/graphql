//! Subscription suites, run on both the compiled subscription plan and forced
//! onto the general executor (`on_executor`), plus compiled-plan equivalence.

#[path = "../common/mod.rs"]
mod common;

mod plan_equivalence;
mod support;
mod timeout_states;

#[path = "."]
mod compiled_plan {
    pub(super) const FORCE_EXECUTOR: bool = false;

    pub(super) mod support {
        use std::ops::Deref;

        use artemis_core::{ExecutionRequest, Schema, StreamResult};

        pub(crate) use crate::support::{PubSub, Receiver, Sender, channel, poll_once};

        #[allow(clippy::result_large_err)]
        pub(crate) async fn subscribe<'s, S>(
            schema: S,
            request: ExecutionRequest,
        ) -> StreamResult<'s>
        where
            S: Deref<Target = Schema> + Send + Sync + 's,
        {
            crate::support::subscribe_with_mode(super::FORCE_EXECUTOR, schema, request).await
        }
    }

    #[path = "graphql_subscription.rs"]
    mod graphql_subscription;
    #[path = "subscription.rs"]
    mod subscription;
    #[path = "subscription_states.rs"]
    mod subscription_states;
}

/// The subscription suites again, with every event forced through the general
/// executor (`SubscriptionPlanProbe::force_dynamic`). Their responses are
/// pinned, so passing both here and in `compiled_plan` shows both paths yield
/// identical responses for every case.
#[allow(clippy::duplicate_mod)]
#[path = "."]
mod on_executor {
    pub(super) const FORCE_EXECUTOR: bool = true;

    pub(super) mod support {
        use std::ops::Deref;

        use artemis_core::{ExecutionRequest, Schema, StreamResult};

        pub(crate) use crate::support::{PubSub, Receiver, Sender, channel, poll_once};

        #[allow(clippy::result_large_err)]
        pub(crate) async fn subscribe<'s, S>(
            schema: S,
            request: ExecutionRequest,
        ) -> StreamResult<'s>
        where
            S: Deref<Target = Schema> + Send + Sync + 's,
        {
            crate::support::subscribe_with_mode(super::FORCE_EXECUTOR, schema, request).await
        }
    }

    #[path = "graphql_subscription.rs"]
    mod graphql_subscription;
    #[path = "subscription.rs"]
    mod subscription;
    #[path = "subscription_states.rs"]
    mod subscription_states;
}
