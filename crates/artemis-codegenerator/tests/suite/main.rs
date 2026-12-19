//! Consolidated non-UI integration test suite for `artemis-codegenerator`.
//!
//! Compile-fail trybuild diagnostics stay in `tests/ui.rs`.

mod behaviour;
mod generator;
mod implicit_states;
mod requirements;
mod snapshots;
#[allow(unreachable_pub)]
pub mod snapshots_compile;
