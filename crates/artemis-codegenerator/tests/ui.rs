//! Compile-fail tests: missing or mistyped resolver, list-stream, and
//! subscription trait methods fail to compile against the generated code
//! in `tests/snapshots/behaviour.rs`.
#[test]
fn ui() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
