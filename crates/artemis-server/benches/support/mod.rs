//! Shared workloads for the `artemis-server` benches.
//!
//! Every workload is built twice over the same SDL and the same resolver
//! logic: once with the server's runtime API and once directly on
//! `artemis-core` (or `artemis-federation`), wired by hand the way an
//! application without the framework would. The difference between the two
//! is the framework's "abstraction tax".

#![allow(dead_code, unreachable_pub)]

mod cache;
mod persisted;
mod startup;
mod subscriptions;
mod workloads;

#[allow(unused_imports)]
pub use self::{
    cache::CacheWorkload, persisted::PersistedWorkload, startup::Startup,
    subscriptions::SubscriptionWorkload, workloads::Workload,
};
