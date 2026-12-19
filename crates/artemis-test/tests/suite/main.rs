//! Consolidated integration test suite for `artemis-test`.

use std::panic::{AssertUnwindSafe, catch_unwind};

/// The message of the panic `f` raises.
pub(crate) fn panic_message(f: impl FnOnce()) -> String {
    let payload = catch_unwind(AssertUnwindSafe(f)).expect_err("expected a panic");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .expect("a string panic payload")
}

mod assertions;
mod caller_locations;
mod federation;
mod implicit_states;
mod merge_agreement;
mod streams;
#[cfg(feature = "http")]
mod transports;
