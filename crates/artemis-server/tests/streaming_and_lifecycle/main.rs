//! Incremental delivery (`@defer`/`@stream`), subscriptions, compiled-plan
//! equivalence, and request/stream timeout suites.

#[path = "../common/mod.rs"]
mod common;

mod incremental;
mod incremental_equivalence;
mod subscription_plan_equivalence;
mod subscription_states;
mod subscriptions;
mod timeout;
