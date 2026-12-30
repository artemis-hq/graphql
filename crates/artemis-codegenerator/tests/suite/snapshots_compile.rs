//! Every checked-in snapshot compiles (and, under `cargo clippy
//! --all-targets -- -D warnings`, passes the workspace lints with only the
//! generated code's documented allowances).

#[rustfmt::skip]
#[path = "../snapshots/bench_runtime.rs"]
pub mod bench_runtime;
#[rustfmt::skip]
#[path = "../snapshots/behaviour.rs"]
pub mod behaviour;
#[rustfmt::skip]
#[path = "../snapshots/conversion_errors.rs"]
pub mod conversion_errors;
#[rustfmt::skip]
#[path = "../snapshots/edge_cases.rs"]
pub mod edge_cases;
#[rustfmt::skip]
#[path = "../snapshots/federation.rs"]
pub mod federation;
#[rustfmt::skip]
#[path = "../snapshots/key_only.rs"]
pub mod key_only;
#[rustfmt::skip]
#[path = "../snapshots/minimal.rs"]
pub mod minimal;
#[rustfmt::skip]
#[path = "../snapshots/split.rs"]
pub mod split;

#[test]
fn snapshots_compile_and_register() {
    // Each snapshot exposes `register_schema` for schema-only registration.
    let _ = edge_cases::register_schema;
    let _ = minimal::register_schema;
    let _ = split::register_schema;
}
