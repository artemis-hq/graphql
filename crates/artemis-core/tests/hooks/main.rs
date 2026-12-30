//! Instrumentation, wrapping hooks, field wrappers, and persisted-operation state suites.

#[path = "../common/mod.rs"]
mod common;

mod cache_control_states;
mod document_cache_hit;
mod field_end_states;
mod field_timing_sessions;
mod field_wrapper_parent;
mod hook_states;
mod parse_validation;
mod persisted_states;
mod request_instrumentations;
mod request_outcome;
mod response_headers_states;
mod timed_execute_states;
mod wrapped_field_states;
mod wrapping_hooks;
