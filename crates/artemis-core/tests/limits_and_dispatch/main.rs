//! Operation guards, depth/parse/complexity limits, and dataloader dispatch suites.

#[path = "../common/mod.rs"]
mod common;

mod allowed_operations;
mod chained_dispatch;
mod dataloader_integration;
mod default_depth_guard;
mod parse_limits;
mod query_complexity;
