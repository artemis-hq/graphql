//! D-3 / S-1 (`spec/Diagnostics.tla` `WorkBoundedByStored`,
//! `spec/StringScan.tla` `OneErrorBuilt`): an error that will be dropped must
//! not be built. Before the fix every dropped lexical error (past `max_errors`,
//! or after the first bad escape in a string) still built a `ParseError`, whose
//! `SourceLocation` scans the source from the start, so 100 KB of `'` took ~5 s.
//!
//! Building an error allocates (the `Box` and its message), so the
//! deterministic signal is that allocations do not grow with the number of
//! dropped errors. This lives in its own integration test binary so the
//! `#[global_allocator]` wrapper only instruments this test rather than adding
//! TLS overhead to every other parser test.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use artemis_parser::{ParseOptions, parse, parse_with_options};

thread_local! {
    static THREAD_ALLOCS: Cell<u64> = const { Cell::new(0) };
}

struct ThreadCountingAllocator;

#[allow(unsafe_code)]
// SAFETY: Delegates directly to `std::alloc::System` while maintaining a
// thread-local allocation count with no drop glue and no re-entrant Rust
// global-allocator calls.
unsafe impl GlobalAlloc for ThreadCountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forwarded directly to `System::alloc` with identical `layout`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            THREAD_ALLOCS.with(|c| c.set(c.get().wrapping_add(1)));
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forwarded directly to `System::alloc_zeroed` with identical `layout`.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            THREAD_ALLOCS.with(|c| c.set(c.get().wrapping_add(1)));
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Forwarded directly to `System::dealloc` with identical `ptr` and `layout`.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: Forwarded directly to `System::realloc` with identical arguments.
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            THREAD_ALLOCS.with(|c| c.set(c.get().wrapping_add(1)));
        }
        new_ptr
    }
}

#[global_allocator]
static ALLOC: ThreadCountingAllocator = ThreadCountingAllocator;

/// A named family of error-heavy documents, by size.
type Case = (&'static str, fn(usize) -> String, ParseOptions);

fn allocs(src: &str, options: ParseOptions) -> u64 {
    let before = THREAD_ALLOCS.with(Cell::get);
    let out = parse_with_options(src, options);
    let after = THREAD_ALLOCS.with(Cell::get);
    assert!(!out.is_ok());
    after.wrapping_sub(before)
}

#[test]
fn dropped_errors_are_not_built() {
    let defaults = ParseOptions::default();
    let few = ParseOptions {
        max_errors: 3,
        ..defaults
    };
    let cases: [Case; 6] = [
        ("bad characters", |n| "'".repeat(n), defaults),
        (
            "bad numbers",
            |n| "{ a(x: [".to_owned() + &"01 ".repeat(n) + "]) }",
            few,
        ),
        (
            "bad escapes in one string",
            |n| format!("{{ a(x: \"{}\") }}", "\\q".repeat(n)),
            defaults,
        ),
        (
            "bad unicode escapes",
            |n| format!("{{ a(x: \"{}\") }}", "\\u{110000}".repeat(n)),
            defaults,
        ),
        (
            "bad enum values past cap",
            |n| format!("enum E {{ {} }}", "true ".repeat(n)),
            few,
        ),
        (
            "empty scalar extensions past cap",
            |n| "extend scalar S ".repeat(n),
            few,
        ),
    ];
    for (name, make, options) in cases {
        let small = allocs(&make(200), options);
        let large = allocs(&make(2_000), options);
        assert_eq!(small, large, "{name}: allocations grow with dropped errors");
    }
    // Still linear end to end: 200 KB of errors parses quickly.
    let src = "'".repeat(200_000);
    let started = std::time::Instant::now();
    assert_eq!(parse(&src).errors.len(), 100);
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
}
