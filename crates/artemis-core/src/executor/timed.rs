//! Explicit lifecycle state machine for single-response execution and
//! request/execute hook settlement (`spec/TimedExecute.tla`), for owned timeouts,
//! an inherited [`Cancellation`], and requests with neither.
//!
//! Coordinates cooperative cancellation checks across parse, prepare, and
//! execute phases for all four single-response entry points (`execute`,
//! `execute_document`, `execute_incremental` single-response branch, and
//! `subscribe` single-response branch) so that:
//!
//! - Once execution commits a terminal response (`Executing -> ExecuteCommitted`)
//!   and begins `on_execute_end`, subsequent wall-clock deadline expiry never
//!   split-brains `on_execute_end` with `on_request_cancelled` or discards the
//!   committed response into `request_timeout_response()`.
//! - `ExecuteAction::Respond`, `ExecuteAction::Future`, and body completion
//!   all pass through the same commit-or-cancel gate before `on_execute_end`.
//! - `RequestAction::Respond` commits only while the request is not cancelled;
//!   after that its started hooks close with `on_request_cancelled`.
//! - Parse and prepare errors and pre-parse / pre-prepare / pre-execute phase
//!   boundaries obey identical cancellation rules across all four entry points.

use std::sync::atomic::{AtomicU8, Ordering};

use crate::executor::{ExecutionResponse, PrepareError};
use crate::instrumentation::{ExecuteHooksRange, RequestHookHandoff, RequestHooks, RequestOutcome};
use crate::resolver::RequestData;
use crate::timeout::{Cancellation, TimeoutBudget, request_timeout_response};

/// Explicit lifecycle phase of a single-response timed execution pipeline.
///
/// Mirrors `TimedExecutePhase` in `spec/TimedExecute.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum TimedExecutePhase {
    /// Before or during `parse_request` (`execute`, `execute_incremental`, `subscribe`).
    Parsing = 0,
    /// After parse succeeded (or initial phase for `execute_document`); before
    /// or during `prepare_operation`.
    Preparing = 1,
    /// Inside `execute_operation_with_phases` / `execute_operation_body`, before
    /// any `on_execute_end` hook has started.
    Executing = 2,
    /// Terminal execution response committed (and `on_execute_end` started/completed
    /// if execute hooks were active); cancellation is now ignored so outer
    /// `on_request_end` runs cleanly and preserves the response.
    ExecuteCommitted = 3,
    /// Terminal settled state (request ended, timed out and cancelled, or handed
    /// off to a streaming branch).
    Done = 4,
}

impl TimedExecutePhase {
    #[inline]
    const fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Parsing,
            1 => Self::Preparing,
            2 => Self::Executing,
            3 => Self::ExecuteCommitted,
            _ => Self::Done,
        }
    }
}

/// Events driving [`timed_execute_transition`].
///
/// Mirrors `TimedExecuteEvent` in `spec/TimedExecute.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TimedExecuteEvent {
    /// `parse_request` succeeded while not cancelled.
    ParseOk,
    /// `prepare_operation` succeeded for a single-response execution while not cancelled.
    PrepareOk,
    /// `parse_request`, `prepare_operation`, or setup produced a request error while not cancelled.
    RequestError,
    /// Execution produced a response while not cancelled (`Respond`, `Future`, or body).
    ExecuteReady,
    /// Outer caller finishes request hooks (`on_request_end`) for a committed response.
    RequestEnd,
    /// Incremental or subscription branch claimed the operation for streaming.
    StreamHandoff,
    /// Cooperative cancellation observed (`cancel.is_cancelled() == true`).
    Cancelled,
}

/// Side effect prescribed by [`timed_execute_transition`].
///
/// Mirrors `TimedExecuteAction` in `spec/TimedExecute.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TimedExecuteAction {
    /// Advance from parsing to preparing.
    ContinueToPrepare,
    /// Advance from preparing to executing.
    ContinueToExecute,
    /// Finish `RequestHooks` (`on_request_end`) and return the request error response.
    CommitRequestError,
    /// Lock in the execution response and run `on_execute_end` (if execute hooks active).
    CommitExecute,
    /// Finish `RequestHooks` (`on_request_end`) and return the committed response.
    FinishRequest,
    /// Disarm `RequestHooks` and hand off to a streaming response.
    HandoffStream,
    /// Trigger cancellation, drop open execute/request hooks (`on_*_cancelled`),
    /// and return `request_timeout_response()`.
    AbortTimeout,
    /// Ignore cancellation observed after `ExecuteCommitted` or `Done`.
    IgnoreCancel,
    /// Unreachable `(phase, event)` pair.
    Invalid,
}

/// Pure transition table for the timed single-response lifecycle
/// (35 `(TimedExecutePhase, TimedExecuteEvent)` pairs).
///
/// Mirrors `TimedExecuteTransition(p, ev)` in `spec/TimedExecute.tla` row for row.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn timed_execute_transition(
    phase: TimedExecutePhase,
    event: TimedExecuteEvent,
) -> (TimedExecutePhase, TimedExecuteAction) {
    use TimedExecuteAction as A;
    use TimedExecuteEvent as E;
    use TimedExecutePhase as P;
    match phase {
        P::Parsing => match event {
            E::ParseOk => (P::Preparing, A::ContinueToPrepare),
            E::RequestError => (P::Done, A::CommitRequestError),
            E::Cancelled => (P::Done, A::AbortTimeout),
            E::PrepareOk | E::ExecuteReady | E::RequestEnd | E::StreamHandoff => {
                (P::Parsing, A::Invalid)
            }
        },
        P::Preparing => match event {
            E::PrepareOk => (P::Executing, A::ContinueToExecute),
            E::RequestError => (P::Done, A::CommitRequestError),
            E::StreamHandoff => (P::Done, A::HandoffStream),
            E::Cancelled => (P::Done, A::AbortTimeout),
            E::ParseOk | E::ExecuteReady | E::RequestEnd => (P::Preparing, A::Invalid),
        },
        P::Executing => match event {
            E::ExecuteReady => (P::ExecuteCommitted, A::CommitExecute),
            E::Cancelled => (P::Done, A::AbortTimeout),
            E::ParseOk | E::PrepareOk | E::RequestError | E::RequestEnd | E::StreamHandoff => {
                (P::Executing, A::Invalid)
            }
        },
        P::ExecuteCommitted => match event {
            E::RequestEnd => (P::Done, A::FinishRequest),
            E::Cancelled => (P::ExecuteCommitted, A::IgnoreCancel),
            E::ParseOk | E::PrepareOk | E::RequestError | E::ExecuteReady | E::StreamHandoff => {
                (P::ExecuteCommitted, A::Invalid)
            }
        },
        P::Done => match event {
            E::Cancelled => (P::Done, A::IgnoreCancel),
            E::ParseOk
            | E::PrepareOk
            | E::RequestError
            | E::ExecuteReady
            | E::RequestEnd
            | E::StreamHandoff => (P::Done, A::Invalid),
        },
    }
}

/// Outcome of the execution stage (`execute_operation_with_phases_outcome` /
/// `execute_operation_body_outcome`).
///
/// Preserves the commit/cancel distinction across the execute-to-request
/// boundary so outer callers never re-check `Cancellation::is_cancelled()`
/// after `on_execute_end` has already completed.
pub(crate) enum ExecuteOutcome {
    /// Response committed before cancellation (`ExecuteCommitted`); outer
    /// `RequestHooks` MUST close with `on_request_end`.
    Committed(ExecutionResponse),
    /// Aborted cooperatively on cancellation (`Done`); execute hooks (if any)
    /// were already cancelled, and outer `RequestHooks` MUST cancel.
    TimedOut,
}

impl ExecuteOutcome {
    /// Convert into an [`ExecutionResponse`] for callers with no outer
    /// `RequestHooks` (e.g. per-event subscription execution).
    #[inline]
    pub(crate) fn into_response(self) -> ExecutionResponse {
        match self {
            Self::Committed(resp) => resp,
            Self::TimedOut => request_timeout_response(),
        }
    }
}

/// Stack-allocated commit state shared across nested `ExecuteHooksRange`
/// layers (`execute_operation_with_phases` and `NextExecute::run`) so inner
/// and outer execute hooks always agree on `CommitExecute` vs `AbortTimeout`.
pub(crate) struct ExecuteCommit {
    phase: AtomicU8,
}

impl ExecuteCommit {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            phase: AtomicU8::new(TimedExecutePhase::Executing as u8),
        }
    }

    #[inline]
    pub(crate) fn phase(&self) -> TimedExecutePhase {
        TimedExecutePhase::from_u8(self.phase.load(Ordering::Acquire))
    }

    /// Check cooperative cancellation before starting more of the execute
    /// chain: a nested `ExecuteHooksRange`, the next layer after
    /// `ExecuteAction::Continue`, or the base executor.
    ///
    /// Returns `true` when execution is already aborted (either `Done`, or
    /// `Executing` observing `cancel.is_cancelled() == true` and transitioning
    /// `Executing -> Done`).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn abort_if_cancelled(&self, cancellation: Option<&Cancellation>) -> bool {
        match self.phase() {
            TimedExecutePhase::ExecuteCommitted => false,
            TimedExecutePhase::Done => {
                if let Some(cancel) = cancellation {
                    cancel.trigger();
                }
                true
            }
            TimedExecutePhase::Executing => {
                if !cancellation.is_some_and(Cancellation::is_cancelled) {
                    return false;
                }
                let (next, action) = timed_execute_transition(
                    TimedExecutePhase::Executing,
                    TimedExecuteEvent::Cancelled,
                );
                debug_assert_eq!(
                    (next, action),
                    (TimedExecutePhase::Done, TimedExecuteAction::AbortTimeout)
                );
                self.phase.store(next as u8, Ordering::Release);
                if let Some(cancel) = cancellation {
                    cancel.trigger();
                }
                true
            }
            TimedExecutePhase::Parsing | TimedExecutePhase::Preparing => {
                unreachable!("ExecuteCommit only operates in Executing/ExecuteCommitted/Done")
            }
        }
    }

    /// Settle a nested `NextExecute::run` guard layer against this commit state.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn settle_nested_guard(
        &self,
        cancellation: Option<&Cancellation>,
        guard: ExecuteHooksRange<'_>,
        mut response: ExecutionResponse,
    ) -> ExecutionResponse {
        match self.phase() {
            TimedExecutePhase::ExecuteCommitted => {
                // An inner execute hook already committed and ran `on_execute_end`:
                // honour `IgnoreCancel` and run `on_execute_end` on this outer layer too.
                guard.finish(&mut response);
                response
            }
            TimedExecutePhase::Done => {
                // Already aborted by an inner layer: cancel this outer layer too.
                if let Some(cancel) = cancellation {
                    cancel.trigger();
                }
                drop(guard);
                request_timeout_response()
            }
            TimedExecutePhase::Executing => {
                let event = if cancellation.is_some_and(Cancellation::is_cancelled) {
                    TimedExecuteEvent::Cancelled
                } else {
                    TimedExecuteEvent::ExecuteReady
                };
                let (next, action) = timed_execute_transition(TimedExecutePhase::Executing, event);
                self.phase.store(next as u8, Ordering::Release);
                match action {
                    TimedExecuteAction::CommitExecute => {
                        guard.finish(&mut response);
                        response
                    }
                    TimedExecuteAction::AbortTimeout => {
                        if let Some(cancel) = cancellation {
                            cancel.trigger();
                        }
                        drop(guard);
                        request_timeout_response()
                    }
                    TimedExecuteAction::ContinueToPrepare
                    | TimedExecuteAction::ContinueToExecute
                    | TimedExecuteAction::CommitRequestError
                    | TimedExecuteAction::FinishRequest
                    | TimedExecuteAction::HandoffStream
                    | TimedExecuteAction::IgnoreCancel
                    | TimedExecuteAction::Invalid => {
                        unreachable!("unexpected action in settle_nested_guard: {action:?}")
                    }
                }
            }
            TimedExecutePhase::Parsing | TimedExecutePhase::Preparing => {
                unreachable!("ExecuteCommit only operates in Executing/ExecuteCommitted/Done")
            }
        }
    }

    /// Settle the outermost `ExecuteHooksRange` of `run_execute_chain` or
    /// `execute_operation_with_phases_outcome`.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn settle_outer_guard(
        &self,
        cancellation: Option<&Cancellation>,
        guard: ExecuteHooksRange<'_>,
        outcome: ExecuteOutcome,
    ) -> ExecuteOutcome {
        match self.phase() {
            TimedExecutePhase::ExecuteCommitted => match outcome {
                ExecuteOutcome::Committed(mut resp) => {
                    guard.finish(&mut resp);
                    ExecuteOutcome::Committed(resp)
                }
                ExecuteOutcome::TimedOut => {
                    unreachable!("ExecuteCommit cannot be ExecuteCommitted on TimedOut")
                }
            },
            TimedExecutePhase::Done => {
                if let Some(cancel) = cancellation {
                    cancel.trigger();
                }
                drop(guard);
                ExecuteOutcome::TimedOut
            }
            TimedExecutePhase::Executing => {
                let cancelled = matches!(outcome, ExecuteOutcome::TimedOut)
                    || cancellation.is_some_and(Cancellation::is_cancelled);
                let event = if cancelled {
                    TimedExecuteEvent::Cancelled
                } else {
                    TimedExecuteEvent::ExecuteReady
                };
                let (next, action) = timed_execute_transition(TimedExecutePhase::Executing, event);
                self.phase.store(next as u8, Ordering::Release);
                match action {
                    TimedExecuteAction::CommitExecute => match outcome {
                        ExecuteOutcome::Committed(mut resp) => {
                            guard.finish(&mut resp);
                            ExecuteOutcome::Committed(resp)
                        }
                        ExecuteOutcome::TimedOut => {
                            unreachable!("a timed out body never raises ExecuteReady")
                        }
                    },
                    TimedExecuteAction::AbortTimeout => {
                        if let Some(cancel) = cancellation {
                            cancel.trigger();
                        }
                        drop(guard);
                        ExecuteOutcome::TimedOut
                    }
                    TimedExecuteAction::ContinueToPrepare
                    | TimedExecuteAction::ContinueToExecute
                    | TimedExecuteAction::CommitRequestError
                    | TimedExecuteAction::FinishRequest
                    | TimedExecuteAction::HandoffStream
                    | TimedExecuteAction::IgnoreCancel
                    | TimedExecuteAction::Invalid => {
                        unreachable!("unexpected action in settle_outer_guard: {action:?}")
                    }
                }
            }
            TimedExecutePhase::Parsing | TimedExecutePhase::Preparing => {
                unreachable!("ExecuteCommit only operates in Executing/ExecuteCommitted/Done")
            }
        }
    }
}

/// Entry gate of a request with its own timeout: returns `true` when it must
/// return [`request_timeout_response`] without running anything.
///
/// The owned timeout puts a fresh [`Cancellation`] into `data`, replacing any
/// inherited one, so an outer request that is already cancelled has to be
/// observed here, before the replacement.
pub(crate) fn timed_entry_aborts(budget: TimeoutBudget, data: &RequestData) -> bool {
    budget.is_expired()
        || TimedExecuteTracker::new_parsing(data.get::<Cancellation>())
            .abort_if_cancelled(&mut None)
}

/// Drives the [`timed_execute_transition`] table for one single-response
/// request across parse, prepare, and execute settlement.
pub(crate) struct TimedExecuteTracker<'a> {
    phase: TimedExecutePhase,
    cancellation: Option<&'a Cancellation>,
}

impl<'a> TimedExecuteTracker<'a> {
    #[inline]
    pub(crate) const fn new_parsing(cancellation: Option<&'a Cancellation>) -> Self {
        Self {
            phase: TimedExecutePhase::Parsing,
            cancellation,
        }
    }

    #[inline]
    pub(crate) const fn new_preparing(cancellation: Option<&'a Cancellation>) -> Self {
        Self {
            phase: TimedExecutePhase::Preparing,
            cancellation,
        }
    }

    #[inline]
    fn is_cancelled(&self) -> bool {
        self.cancellation.is_some_and(Cancellation::is_cancelled)
    }

    /// Check cooperative cancellation at a phase boundary (`PreParse`,
    /// `PrePrepare`, `PreExecute`). Returns `true` if the pipeline aborted
    /// (`cancel.trigger()` ran and `request_hooks` was dropped).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn abort_if_cancelled(
        &mut self,
        request_hooks: &mut Option<RequestHooks<'_>>,
    ) -> bool {
        if !self.is_cancelled() {
            return false;
        }
        let (next, action) = timed_execute_transition(self.phase, TimedExecuteEvent::Cancelled);
        self.phase = next;
        match action {
            TimedExecuteAction::AbortTimeout => {
                if let Some(cancel) = self.cancellation {
                    cancel.trigger();
                }
                drop(request_hooks.take());
                true
            }
            TimedExecuteAction::IgnoreCancel => false,
            TimedExecuteAction::ContinueToPrepare
            | TimedExecuteAction::ContinueToExecute
            | TimedExecuteAction::CommitRequestError
            | TimedExecuteAction::CommitExecute
            | TimedExecuteAction::FinishRequest
            | TimedExecuteAction::HandoffStream
            | TimedExecuteAction::Invalid => {
                unreachable!("unexpected cancel action: {action:?}")
            }
        }
    }

    /// Handle the outcome of `parse_request`, enforcing consistent cancellation
    /// checking on both `Ok` (before prepare) and `Err` (before `on_request_end`).
    #[inline]
    pub(crate) fn on_parse_result<T>(
        &mut self,
        res: Result<T, ExecutionResponse>,
        request_hooks: &mut Option<RequestHooks<'_>>,
    ) -> Result<T, ExecutionResponse> {
        if self.abort_if_cancelled(request_hooks) {
            return Err(request_timeout_response());
        }
        match res {
            Ok(val) => {
                let (next, action) =
                    timed_execute_transition(self.phase, TimedExecuteEvent::ParseOk);
                debug_assert_eq!(
                    (next, action),
                    (
                        TimedExecutePhase::Preparing,
                        TimedExecuteAction::ContinueToPrepare
                    )
                );
                self.phase = next;
                Ok(val)
            }
            Err(resp) => {
                Err(self.commit_request_error(resp, RequestOutcome::ParseFailed, request_hooks))
            }
        }
    }

    /// Handle a request error produced during `Parsing` or `Preparing`
    /// (validation, operation selection, variable coercion, disallowed
    /// operation, or subscription setup error).
    #[inline]
    pub(crate) fn finish_request_error(
        &mut self,
        resp: ExecutionResponse,
        outcome: RequestOutcome<'_>,
        request_hooks: &mut Option<RequestHooks<'_>>,
    ) -> ExecutionResponse {
        if self.abort_if_cancelled(request_hooks) {
            return request_timeout_response();
        }
        self.commit_request_error(resp, outcome, request_hooks)
    }

    #[inline]
    fn commit_request_error(
        &mut self,
        mut resp: ExecutionResponse,
        outcome: RequestOutcome<'_>,
        request_hooks: &mut Option<RequestHooks<'_>>,
    ) -> ExecutionResponse {
        let (next, action) = timed_execute_transition(self.phase, TimedExecuteEvent::RequestError);
        debug_assert_eq!(
            (next, action),
            (
                TimedExecutePhase::Done,
                TimedExecuteAction::CommitRequestError
            )
        );
        self.phase = next;
        if let Some(h) = request_hooks.take() {
            h.finish(outcome, Some(&mut resp));
        }
        resp
    }

    /// Handle the result of `prepare_operation` / `prepare_operation_parts`
    /// before branching on subscription / incremental / single-response.
    #[inline]
    pub(crate) fn on_prepare_result<T>(
        &mut self,
        res: Result<T, PrepareError>,
        request_hooks: &mut Option<RequestHooks<'_>>,
    ) -> Result<T, ExecutionResponse> {
        if self.abort_if_cancelled(request_hooks) {
            return Err(request_timeout_response());
        }
        match res {
            Ok(val) => Ok(val),
            Err(err) => {
                Err(self.commit_request_error(err.response, err.kind.into_outcome(), request_hooks))
            }
        }
    }

    /// Disarm `RequestHooks` and transition `Preparing -> Done` for immediate
    /// atomic handoff into [`OwnedRequestHooks`](crate::instrumentation::OwnedRequestHooks).
    #[inline]
    pub(crate) fn handoff_stream(
        &mut self,
        request_hooks: &mut Option<RequestHooks<'_>>,
    ) -> RequestHookHandoff {
        let (next, action) = timed_execute_transition(self.phase, TimedExecuteEvent::StreamHandoff);
        debug_assert_eq!(
            (next, action),
            (TimedExecutePhase::Done, TimedExecuteAction::HandoffStream)
        );
        self.phase = next;
        request_hooks
            .take()
            .map_or(RequestHookHandoff::EMPTY, RequestHooks::into_handoff)
    }

    /// Advance from `Preparing` to `Executing` right before entering
    /// `execute_operation_with_phases_outcome` / `execute_operation_body_outcome`.
    #[inline]
    pub(crate) fn enter_execute(&mut self) {
        let (next, action) = timed_execute_transition(self.phase, TimedExecuteEvent::PrepareOk);
        debug_assert_eq!(
            (next, action),
            (
                TimedExecutePhase::Executing,
                TimedExecuteAction::ContinueToExecute
            )
        );
        self.phase = next;
    }

    /// Settle the outer request hooks after execution completes.
    ///
    /// Returns `Ok(response)` when execution committed (running `on_request_end`
    /// without re-checking cancellation) or `Err(request_timeout_response())`
    /// when execution timed out (dropping `request_hooks` to run
    /// `on_request_cancelled`).
    #[inline]
    pub(crate) fn settle_execute(
        &mut self,
        outcome: ExecuteOutcome,
        request_outcome: RequestOutcome<'_>,
        request_hooks: Option<RequestHooks<'_>>,
    ) -> Result<ExecutionResponse, ExecutionResponse> {
        match outcome {
            ExecuteOutcome::Committed(mut resp) => {
                // Execute stage already transitioned `Executing -> ExecuteCommitted`
                // before `on_execute_end`; finish outer request hooks directly
                // without re-checking cancellation (`ExecuteCommitted -> Done`).
                let (committed, commit_act) =
                    timed_execute_transition(self.phase, TimedExecuteEvent::ExecuteReady);
                debug_assert_eq!(
                    (committed, commit_act),
                    (
                        TimedExecutePhase::ExecuteCommitted,
                        TimedExecuteAction::CommitExecute
                    )
                );
                let (done, finish_act) =
                    timed_execute_transition(committed, TimedExecuteEvent::RequestEnd);
                debug_assert_eq!(
                    (done, finish_act),
                    (TimedExecutePhase::Done, TimedExecuteAction::FinishRequest)
                );
                self.phase = done;
                if let Some(h) = request_hooks {
                    h.finish(request_outcome, Some(&mut resp));
                }
                Ok(resp)
            }
            ExecuteOutcome::TimedOut => {
                let (done, action) =
                    timed_execute_transition(self.phase, TimedExecuteEvent::Cancelled);
                debug_assert_eq!(
                    (done, action),
                    (TimedExecutePhase::Done, TimedExecuteAction::AbortTimeout)
                );
                self.phase = done;
                if let Some(cancel) = self.cancellation {
                    cancel.trigger();
                }
                drop(request_hooks);
                Err(request_timeout_response())
            }
        }
    }
}
