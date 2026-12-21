//! Operation guards, depth/parse/complexity limits, and dataloader dispatch suites.

#[path = "../common/mod.rs"]
mod common;

mod allowed_operations;
mod chained_dispatch;
mod chained_dispatch_states;
mod dataloader_integration;
mod default_depth_guard;
mod introspection;
mod parse_limits;
mod query_complexity;
