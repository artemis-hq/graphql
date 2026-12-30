//! The parser's error list and its cap, as one explicit state machine.
//!
//! Model-checked in `spec/Diagnostics.tla`. [`Diagnostics`] is the only writer
//! of the error list. Its [`Phase`] is derived from the list's length, never
//! stored, and every raised error goes through [`on_raise`]:
//!
//! | phase      | raise                                         |
//! |------------|-----------------------------------------------|
//! | Clean      | keep; Collecting, or Saturated if it fills it |
//! | Collecting | keep; Collecting, or Saturated if it fills it |
//! | Saturated  | drop; Saturated                               |
//!
//! An error is *built* (message plus [`crate::SourceLocation`], which scans the
//! source up to the error) only when the table keeps it, so a document full of
//! errors costs the same as one with `max_errors` errors. The cap is at least
//! one: the first error is always kept, so a failed parse (including a token-
//! or comment-limit abort, which returns a truncated document) is never
//! reported as a success.

use crate::error::ParseError;

/// Where the error list is in its lifecycle. Derived by [`Diagnostics::phase`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// No error raised yet.
    Clean,
    /// At least one error kept, room for more.
    Collecting,
    /// The list is full; further errors are dropped without being built.
    Saturated,
}

/// What happens to a raised error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Build it and append it to the list.
    Keep,
    /// Do not build it.
    Drop,
}

/// The transition table (`RaiseNext` / `RaiseDisposition` in
/// `spec/Diagnostics.tla`). `fills_last_slot` is whether keeping this error
/// fills the list.
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn on_raise(phase: Phase, fills_last_slot: bool) -> (Phase, Disposition) {
    match phase {
        Phase::Clean | Phase::Collecting => {
            let next = if fills_last_slot {
                Phase::Saturated
            } else {
                Phase::Collecting
            };
            (next, Disposition::Keep)
        }
        Phase::Saturated => (Phase::Saturated, Disposition::Drop),
    }
}

/// The errors of one parse, capped at `max(max_errors, 1)`.
#[derive(Debug, Clone)]
pub(crate) struct Diagnostics {
    errors: Vec<ParseError>,
    cap: usize,
}

impl Diagnostics {
    #[inline]
    pub(crate) fn new(max_errors: usize) -> Self {
        Self {
            errors: Vec::new(),
            cap: if max_errors == 0 { 1 } else { max_errors },
        }
    }

    #[inline]
    pub(crate) fn phase(&self) -> Phase {
        if self.errors.is_empty() {
            Phase::Clean
        } else if self.errors.len() < self.cap {
            Phase::Collecting
        } else {
            Phase::Saturated
        }
    }

    /// Whether the next raised error will be kept, so is worth building
    /// (`phase() != Saturated`).
    #[inline]
    pub(crate) fn wants(&self) -> bool {
        self.errors.len() < self.cap
    }

    /// Raise an error. `build` runs only if the error is kept.
    #[inline]
    pub(crate) fn raise(&mut self, build: impl FnOnce() -> ParseError) {
        let fills_last_slot = self.errors.len() + 1 >= self.cap;
        match on_raise(self.phase(), fills_last_slot) {
            (_, Disposition::Keep) => self.errors.push(build()),
            (_, Disposition::Drop) => {}
        }
    }

    /// Raise an error the lexer has already decided about: it builds an error
    /// only when told [`Self::wants`], and returns `None` otherwise.
    #[inline]
    pub(crate) fn record(&mut self, err: Option<Box<ParseError>>) {
        match err {
            Some(err) => self.raise(|| *err),
            None => {
                debug_assert_eq!(self.phase(), Phase::Saturated);
            }
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.errors.is_empty()
    }

    #[inline]
    pub(crate) fn into_vec(self) -> Vec<ParseError> {
        self.errors
    }
}
