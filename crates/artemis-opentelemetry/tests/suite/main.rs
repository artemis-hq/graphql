//! Consolidated integration test suite for `artemis-opentelemetry`.
//!
//! `tests/global_propagator.rs` stays in its own binary because it mutates
//! OpenTelemetry's process-global text-map propagator.

mod common;
mod implicit_states;
mod persisted_requests;
mod spans;
