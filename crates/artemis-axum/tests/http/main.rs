//! HTTP, multipart incremental, persisted operations, response headers, timeout,
//! `ftv1`, GET mutation guard, and integration suites for `artemis-axum`.

#[path = "../common/mod.rs"]
mod common;
#[path = "../streaming_support/mod.rs"]
mod streaming_support;

mod composable_hooks;
mod ftv1;
mod get_mutation_guard;
mod implicit_states;
mod incremental;
mod integration;
mod multipart_slabs;
mod persisted_operations;
mod persisted_states;
mod response_headers;
mod response_serialize;
mod spec;
mod timeout;
