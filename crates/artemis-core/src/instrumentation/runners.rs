//! Internal lifecycle guards and phase runners for [`Instrumentation`].

use std::cell::Cell;
use std::ops::Deref;
use std::sync::Arc;

use artemis_parser as ast;

use super::{
    DocumentCacheStatus, DynExecuteBase, DynFieldBase, ExecuteAction, ExecuteContext, ExecutionId,
    ExecutionInfo, FieldInstrumentationContext, FieldWrapContext, FnExecuteBase, FnSubscribeBase,
    Instrumentation, InstrumentationPhases, NextExecute, NextField, NextParse, NextSubscribe,
    NextValidate, OwnedInstrumentations, ParseContext, ParseResult, ParseValidationState,
    PhaseMasks, RequestAction, RequestContext, RequestEndContext, RequestOutcome,
    RequestRefOverrides, RequestStates, SubscribeContext, ValidateContext, ValidateResult,
    next_slot_with_phase, slot_has_field_callbacks, slot_has_phase,
};
use crate::error::{PathSegment, SourceLocation};
use crate::executor::{ExecutionRequest, ExecutionResponse, TimedExecuteTracker};
use crate::local_context::{LocalContext, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, RequestData, ResolveFuture, ResolveStep};
use crate::subscription::EventStream;
use crate::timeout::{Cancellation, request_timeout_response};
use crate::types::{FieldDef, ObjectType, Schema};
use crate::value::Value;

// ---------------------------------------------------------------------------
// Internal lifecycle guards and phase runners
// ---------------------------------------------------------------------------

/// Phase of one hook guard closing the hooks it opened (`on_request_start` /
/// `on_execute_start` ran): every one of them gets exactly one of the end
/// and cancelled hooks, whichever hook panics.
///
/// Model-checked in `spec/HookClose.tla`; [`close_transition`] is pinned to
/// that spec's transition table by a unit test. [`close_hooks`] is the only
/// code that runs a close loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClosePhase {
    /// Hooks are open; nothing closed yet.
    Open,
    /// Calling the end hook of each remaining hook, innermost first.
    Ending,
    /// Calling the cancelled hook of each remaining hook, innermost first.
    Cancelling,
    /// Every hook was closed.
    Closed,
}

/// Event driving a [`ClosePhase`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseEvent {
    /// The request or execution completed with a response.
    Finish,
    /// The guard was dropped (future or stream dropped, unwind through it).
    Cancel,
    /// The close hook just called panicked (the panic was caught).
    HookPanicked,
    /// No open hook remains.
    Drained,
}

/// What a [`close_transition`] asks the guard to do next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseAction {
    /// Call the end hook of every hook still open.
    EndRest,
    /// Call the cancelled hook of every hook still open.
    CancelRest,
    /// Nothing.
    Nothing,
}

/// Pure transition function of a hook guard's close (`spec/HookClose.tla`).
///
/// A close hook that panics is closed (it was called once); the hooks outer
/// to it are cancelled rather than ended, as for any other unwind.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn close_transition(
    phase: ClosePhase,
    event: CloseEvent,
) -> (ClosePhase, CloseAction) {
    use CloseAction as A;
    use CloseEvent as E;
    use ClosePhase as P;
    match phase {
        P::Open => match event {
            E::Finish => (P::Ending, A::EndRest),
            E::Cancel => (P::Cancelling, A::CancelRest),
            E::HookPanicked => (P::Open, A::Nothing),
            E::Drained => (P::Closed, A::Nothing),
        },
        P::Ending => match event {
            E::HookPanicked => (P::Cancelling, A::CancelRest),
            E::Drained => (P::Closed, A::Nothing),
            E::Finish | E::Cancel => (P::Ending, A::Nothing),
        },
        P::Cancelling => match event {
            E::HookPanicked => (P::Cancelling, A::CancelRest),
            E::Drained => (P::Closed, A::Nothing),
            E::Finish | E::Cancel => (P::Cancelling, A::Nothing),
        },
        P::Closed => match event {
            E::Finish | E::Cancel | E::HookPanicked | E::Drained => (P::Closed, A::Nothing),
        },
    }
}

/// How [`close_hooks`] closes one hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HookClose {
    /// Call `on_request_end` / `on_execute_end`.
    End,
    /// Call `on_request_cancelled` / `on_execute_cancelled`.
    Cancelled,
}

/// Close each slot of `slots` (in close order) once, driven by
/// [`close_transition`] from `Open` with `event` (`Finish` or `Cancel`).
///
/// `close` runs under `catch_unwind`: a panicking close hook does not leave
/// the outer hooks unclosed or close a hook twice. `slots` runs outside it, so
/// `close` itself skips slots that are not open: past 64 instrumentations that
/// check calls the user's `Instrumentation::phases()`. The first panic is
/// resumed once every hook is closed. The caller disarms its own guard before
/// calling this, so the guard's `Drop` never closes these slots again.
pub(crate) fn close_hooks(
    event: CloseEvent,
    slots: impl Iterator<Item = usize>,
    mut close: impl FnMut(usize, HookClose),
) {
    let mut phase = close_transition(ClosePhase::Open, event).0;
    let mut payload = None;
    for i in slots {
        let how = if matches!(phase, ClosePhase::Ending) {
            HookClose::End
        } else {
            HookClose::Cancelled
        };
        if let Err(p) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| close(i, how))) {
            phase = close_transition(phase, CloseEvent::HookPanicked).0;
            payload.get_or_insert(p);
        }
    }
    debug_assert_eq!(
        close_transition(phase, CloseEvent::Drained).0,
        ClosePhase::Closed
    );
    if let Some(p) = payload {
        std::panic::resume_unwind(p);
    }
}

/// How [`close_request_hooks`] closes open request hooks.
///
/// Couples the close mode with its valid payload so [`Self::Cancel`] cannot
/// carry a response or non-`Cancelled` outcome, and [`Self::Finish`] always
/// specifies the terminal [`RequestOutcome`].
pub(crate) enum RequestClose<'a> {
    /// Normal request completion (`on_request_end` with `outcome` and optional
    /// mutable response; switches to `on_request_cancelled` with
    /// [`RequestOutcome::Cancelled`] for remaining outer hooks if a hook
    /// panics).
    Finish {
        outcome: RequestOutcome<'a>,
        response: Option<&'a mut ExecutionResponse>,
    },
    /// Request cancellation (`on_request_cancelled` with
    /// [`RequestOutcome::Cancelled`]).
    Cancel,
}

/// Close the request hooks of slots `0..started` that `is_open` accepts, in
/// reverse (onion) order, through [`close_hooks`]. A panic in `is_open` counts
/// as a panic of that slot's close hook.
#[expect(clippy::too_many_arguments)]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn close_request_hooks(
    schema: &Schema,
    data: &RequestData,
    extensions: &OrderedMap<String, Value>,
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    started: usize,
    is_open: impl Fn(usize) -> bool,
    document_cache: DocumentCacheStatus,
    close: RequestClose<'_>,
) {
    let (event, finish_outcome, mut response) = match close {
        RequestClose::Finish { outcome, response } => {
            debug_assert!(
                !matches!(outcome, RequestOutcome::Cancelled),
                "RequestClose::Finish must not carry RequestOutcome::Cancelled"
            );
            (CloseEvent::Finish, outcome, response)
        }
        RequestClose::Cancel => (CloseEvent::Cancel, RequestOutcome::Cancelled, None),
    };
    close_hooks(event, (0..started).rev(), |i, how| {
        if !is_open(i) {
            return;
        }
        let outcome = match how {
            HookClose::End => finish_outcome,
            HookClose::Cancelled => RequestOutcome::Cancelled,
        };
        let ctx = RequestEndContext {
            schema,
            data,
            extensions,
            state: states.get(i),
            outcome,
            document_cache,
        };
        match how {
            HookClose::End => instrumentations[i].on_request_end(&ctx, response.as_deref_mut()),
            HookClose::Cancelled => instrumentations[i].on_request_cancelled(&ctx),
        }
    });
}

/// Ownership phase of an open request-hook guard across the streaming handoff
/// lifecycle (`spec/HookClose.tla`).
///
/// There is intentionally no `Unguarded` variant: every user-supplied callback
/// or `Drop` during setup, post-subscribe handoff, and streaming runs under an
/// armed RAII guard (`SetupGuard`, `OwnedGuard`, or `StreamGuard`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HookOwnerPhase {
    /// Borrowed [`RequestHooks`] guards request setup (`parse`, `prepare`,
    /// `create_source_event_stream`, `analyse`, single-response execute).
    SetupGuard,
    /// Owned [`OwnedRequestHooks`] guards post-handoff setup (dropping unused
    /// `ExecutionRequest` fields, `BatchDispatcher::is_active` + drop,
    /// `Instrumentation::field_wrapper`, `StreamTimeoutHandoff` conversion).
    OwnedGuard,
    /// The returned stream owns the guard for the life of the stream. For a
    /// subscription that is `Subscription` (closed by `SourceEventMapper`, or
    /// by its own `Drop`). An `IncrementalStream` publisher keeps the same
    /// [`OwnedRequestHooks`] value, moved into its future, so that guard still
    /// closes as [`Self::OwnedGuard`].
    StreamGuard,
    /// The open request hooks were closed (or none were open).
    Closed,
}

/// Event driving [`hook_owner_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HookOwnerEvent {
    /// Atomically transfer from [`RequestHooks`] into [`OwnedRequestHooks`]
    /// via [`RequestHookHandoff`] with zero intervening user code or drops.
    HandoffToOwned,
    /// Atomically transfer from [`OwnedRequestHooks`] into the live stream
    /// guard (`SourceEventMapper` / `Subscription` or `IncrementalStream`).
    TransferToStream,
    /// Terminal close (`finish`, `cancel`, or unwind) through whichever guard
    /// currently owns the open hooks.
    Close,
}

/// Action prescribed by [`hook_owner_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HookOwnerAction {
    /// Arm [`OwnedRequestHooks`] from [`RequestHookHandoff`].
    ArmOwnedGuard,
    /// Arm the live stream guard from [`OwnedRequestHooks`].
    ArmStreamGuard,
    /// Disarm the active guard and close all open hooks once via [`close_hooks`].
    CloseActiveGuard,
    /// Guard is already `Closed`; do nothing.
    Noop,
    /// Unreachable `(phase, event)` pair.
    Invalid,
}

/// Pure transition table for request-hook ownership across streaming handoffs
/// (12 `(HookOwnerPhase, HookOwnerEvent)` pairs; mirrors `OwnerTransition` in
/// `spec/HookClose.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn hook_owner_transition(
    phase: HookOwnerPhase,
    event: HookOwnerEvent,
) -> (HookOwnerPhase, HookOwnerAction) {
    use HookOwnerAction as A;
    use HookOwnerEvent as E;
    use HookOwnerPhase as P;
    match phase {
        P::SetupGuard => match event {
            E::HandoffToOwned => (P::OwnedGuard, A::ArmOwnedGuard),
            E::Close => (P::Closed, A::CloseActiveGuard),
            E::TransferToStream => (P::SetupGuard, A::Invalid),
        },
        P::OwnedGuard => match event {
            E::TransferToStream => (P::StreamGuard, A::ArmStreamGuard),
            E::Close => (P::Closed, A::CloseActiveGuard),
            E::HandoffToOwned => (P::OwnedGuard, A::Invalid),
        },
        P::StreamGuard => match event {
            E::Close => (P::Closed, A::CloseActiveGuard),
            E::HandoffToOwned | E::TransferToStream => (P::StreamGuard, A::Invalid),
        },
        P::Closed => match event {
            E::Close => (P::Closed, A::Noop),
            E::HandoffToOwned | E::TransferToStream => (P::Closed, A::Invalid),
        },
    }
}

/// Linear handoff token proving that a borrowed [`RequestHooks`] guard was
/// disarmed solely to transfer ownership immediately into
/// [`OwnedRequestHooks::from_handoff`] with zero intervening user code or user
/// drops (`HookOwnerPhase::SetupGuard` -> `HookOwnerPhase::OwnedGuard`).
#[must_use = "must be transferred immediately into OwnedRequestHooks::from_handoff"]
pub(crate) struct RequestHookHandoff {
    started: usize,
}

impl RequestHookHandoff {
    /// Empty handoff (no active `REQUEST` hooks to guard).
    pub(crate) const EMPTY: Self = Self { started: 0 };
}

/// Runs `on_request_start` for every instrumentation in registration order and
/// tracks how many entered so `on_request_end` / `on_request_cancelled` close
/// them in reverse (onion) order.
pub(crate) struct RequestHooks<'a> {
    schema: &'a Schema,
    data: &'a RequestData,
    extensions: &'a OrderedMap<String, Value>,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    request_mask: u64,
    started: usize,
    /// Written directly by the parse chain, so a panic after the lookup still
    /// reports it to `on_request_cancelled`.
    document_cache: Cell<DocumentCacheStatus>,
}

impl<'a> RequestHooks<'a> {
    pub(crate) fn new(
        schema: &'a Schema,
        data: &'a RequestData,
        extensions: &'a OrderedMap<String, Value>,
        instrumentations: &'a [Arc<dyn Instrumentation>],
        states: &'a RequestStates,
        request_mask: u64,
        started: usize,
    ) -> Self {
        Self {
            schema,
            data,
            extensions,
            instrumentations,
            states,
            request_mask,
            started,
            document_cache: Cell::new(DocumentCacheStatus::NotRun),
        }
    }

    /// The slot [`run_parse_chain`] records the document cache lookup in.
    #[inline]
    pub(crate) fn document_cache_slot(&self) -> &Cell<DocumentCacheStatus> {
        &self.document_cache
    }

    pub(crate) fn finish(
        self,
        outcome: RequestOutcome<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        // Disarm first: `close_hooks` closes each hook exactly once even if
        // one of them panics.
        let this = std::mem::ManuallyDrop::new(self);
        this.close(RequestClose::Finish { outcome, response });
    }

    fn close(&self, close: RequestClose<'_>) {
        close_request_hooks(
            self.schema,
            self.data,
            self.extensions,
            self.instrumentations,
            self.states,
            self.started,
            |i| {
                slot_has_phase(
                    self.instrumentations,
                    self.states,
                    self.request_mask,
                    i,
                    InstrumentationPhases::REQUEST,
                )
            },
            self.document_cache.get(),
            close,
        );
    }

    /// Disarm this borrowed guard and return a linear [`RequestHookHandoff`]
    /// token to transfer immediately into [`OwnedRequestHooks::from_handoff`]
    /// without running any user code or dropping user-controlled fields in
    /// between.
    pub(crate) fn into_handoff(self) -> RequestHookHandoff {
        let (next, action) =
            hook_owner_transition(HookOwnerPhase::SetupGuard, HookOwnerEvent::HandoffToOwned);
        debug_assert_eq!(
            (next, action),
            (HookOwnerPhase::OwnedGuard, HookOwnerAction::ArmOwnedGuard)
        );
        let started = self.started;
        std::mem::forget(self);
        RequestHookHandoff { started }
    }
}

impl Drop for RequestHooks<'_> {
    fn drop(&mut self) {
        self.close(RequestClose::Cancel);
    }
}

/// Narrow `masks` to the slots left active by `on_request_start`, before the
/// entry point arms the [`RequestHooks`] of its setup.
///
/// Past 64 instrumentations this calls `Instrumentation::phases()` again, so
/// it runs under its own `RequestHooks`: a panic there cancels every started
/// hook. The caller must run no user code between this call and arming its own
/// guard over the same slots.
pub(crate) fn narrow_started_masks(
    schema: &Schema,
    data: &RequestData,
    extensions: &OrderedMap<String, Value>,
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    masks: PhaseMasks,
    started: usize,
) -> PhaseMasks {
    let guard = RequestHooks::new(
        schema,
        data,
        extensions,
        instrumentations,
        states,
        masks.request,
        started,
    );
    let narrowed = masks.filter_by_states(instrumentations, states);
    std::mem::forget(guard);
    narrowed
}

/// Owned request resources carried inside [`OwnedRequestHooks`].
pub(crate) struct OwnedRequestHooksParts<S> {
    pub(crate) schema: S,
    pub(crate) data: RequestData,
    pub(crate) extensions: OrderedMap<String, Value>,
    pub(crate) instrumentations: OwnedInstrumentations,
    pub(crate) states: RequestStates,
    pub(crate) request_mask: u64,
    pub(crate) document_cache: DocumentCacheStatus,
}

/// Explicit state of [`OwnedRequestHooks`]: `started` exists only while `Open`,
/// and `Transferred` makes post-transfer double-close structurally impossible.
enum OwnedHookGuardState<S> {
    /// The first `started` request hooks entered `on_request_start` and have
    /// not been closed or transferred yet (`started > 0`).
    Open {
        parts: OwnedRequestHooksParts<S>,
        started: usize,
    },
    /// Request hooks were closed (via `finish` or `Drop`), or none were open;
    /// owned resources remain accessible for the lifetime of the stream.
    Closed { parts: OwnedRequestHooksParts<S> },
    /// Ownership was transferred atomically into the live stream guard
    /// (`Subscription` / `SourceEventMapper`).
    Transferred,
}

/// Owned counterpart of [`RequestHooks`] for streaming responses
/// ([`crate::ResponseStream`] from `subscribe` and `execute_incremental`) that
/// outlive the setup call and guard post-handoff setup steps (`OwnedGuard` in
/// `spec/HookClose.tla`).
pub(crate) struct OwnedRequestHooks<S: Deref<Target = Schema>> {
    state: OwnedHookGuardState<S>,
}

impl<S: Deref<Target = Schema>> OwnedRequestHooks<S> {
    /// Construct an owned guard from a [`RequestHookHandoff`] token produced
    /// by [`RequestHooks::into_handoff`] (or [`RequestHookHandoff::EMPTY`]).
    #[expect(clippy::needless_pass_by_value, clippy::too_many_arguments)] // linear token: consumed by value so it cannot be reused
    pub(crate) fn from_handoff(
        schema: S,
        data: RequestData,
        extensions: OrderedMap<String, Value>,
        instrumentations: OwnedInstrumentations,
        states: RequestStates,
        request_mask: u64,
        document_cache: DocumentCacheStatus,
        handoff: RequestHookHandoff,
    ) -> Self {
        let parts = OwnedRequestHooksParts {
            schema,
            data,
            extensions,
            instrumentations,
            states,
            request_mask,
            document_cache,
        };
        let state = if handoff.started == 0 {
            OwnedHookGuardState::Closed { parts }
        } else {
            OwnedHookGuardState::Open {
                parts,
                started: handoff.started,
            }
        };
        Self { state }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn parts(&self) -> &OwnedRequestHooksParts<S> {
        match &self.state {
            OwnedHookGuardState::Open { parts, .. } | OwnedHookGuardState::Closed { parts } => {
                parts
            }
            OwnedHookGuardState::Transferred => {
                unreachable!("OwnedRequestHooks accessed after transfer")
            }
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn parts_mut(&mut self) -> &mut OwnedRequestHooksParts<S> {
        match &mut self.state {
            OwnedHookGuardState::Open { parts, .. } | OwnedHookGuardState::Closed { parts } => {
                parts
            }
            OwnedHookGuardState::Transferred => {
                unreachable!("OwnedRequestHooks accessed after transfer")
            }
        }
    }

    #[inline]
    pub(crate) fn schema(&self) -> &Schema {
        &self.parts().schema
    }

    #[inline]
    pub(crate) fn data(&self) -> &RequestData {
        &self.parts().data
    }

    #[inline]
    pub(crate) fn data_mut(&mut self) -> &mut RequestData {
        &mut self.parts_mut().data
    }

    #[inline]
    pub(crate) fn extensions(&self) -> &OrderedMap<String, Value> {
        &self.parts().extensions
    }

    #[inline]
    pub(crate) fn instrumentations(&self) -> &[Arc<dyn Instrumentation>] {
        self.parts().instrumentations.as_slice()
    }

    #[inline]
    pub(crate) fn states(&self) -> &RequestStates {
        &self.parts().states
    }

    #[inline]
    pub(crate) fn document_cache(&self) -> DocumentCacheStatus {
        self.parts().document_cache
    }

    /// Atomically disarm this guard (`Open`/`Closed` -> `Transferred`) and
    /// return its owned resources together with the open `started` count for
    /// immediate transfer into the live subscription stream guard
    /// (`Subscription` / `SourceEventMapper`).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn into_parts(mut self) -> (OwnedRequestHooksParts<S>, usize) {
        match std::mem::replace(&mut self.state, OwnedHookGuardState::Transferred) {
            OwnedHookGuardState::Open { parts, started } => {
                let (next, action) = hook_owner_transition(
                    HookOwnerPhase::OwnedGuard,
                    HookOwnerEvent::TransferToStream,
                );
                debug_assert_eq!(
                    (next, action),
                    (HookOwnerPhase::StreamGuard, HookOwnerAction::ArmStreamGuard)
                );
                (parts, started)
            }
            OwnedHookGuardState::Closed { parts } => (parts, 0),
            OwnedHookGuardState::Transferred => {
                unreachable!("OwnedRequestHooks::into_parts called after transfer")
            }
        }
    }

    pub(crate) fn finish(
        mut self,
        outcome: RequestOutcome<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        self.apply_close(RequestClose::Finish { outcome, response });
    }

    /// Close the open request hooks once, whichever of `finish` / `Drop` comes
    /// first.
    ///
    /// Transitions to `Closed` *before* running any hook, so a panicking
    /// `on_request_end` cannot make the subsequent `Drop` close the hooks a
    /// second time (`close_hooks` already switches the remaining outer hooks
    /// to `on_request_cancelled`).
    #[deny(clippy::wildcard_enum_match_arm)]
    fn apply_close(&mut self, close: RequestClose<'_>) {
        let started = match std::mem::replace(&mut self.state, OwnedHookGuardState::Transferred) {
            OwnedHookGuardState::Open { parts, started } => {
                let (next, action) =
                    hook_owner_transition(HookOwnerPhase::OwnedGuard, HookOwnerEvent::Close);
                debug_assert_eq!(
                    (next, action),
                    (HookOwnerPhase::Closed, HookOwnerAction::CloseActiveGuard)
                );
                self.state = OwnedHookGuardState::Closed { parts };
                started
            }
            OwnedHookGuardState::Closed { parts } => {
                let (next, action) =
                    hook_owner_transition(HookOwnerPhase::Closed, HookOwnerEvent::Close);
                debug_assert_eq!(
                    (next, action),
                    (HookOwnerPhase::Closed, HookOwnerAction::Noop)
                );
                self.state = OwnedHookGuardState::Closed { parts };
                return;
            }
            OwnedHookGuardState::Transferred => return,
        };
        let OwnedHookGuardState::Closed { parts } = &self.state else {
            unreachable!("transitioned to Closed above");
        };
        let insts = parts.instrumentations.as_slice();
        close_request_hooks(
            &parts.schema,
            &parts.data,
            &parts.extensions,
            insts,
            &parts.states,
            started,
            |i| {
                slot_has_phase(
                    insts,
                    &parts.states,
                    parts.request_mask,
                    i,
                    InstrumentationPhases::REQUEST,
                )
            },
            parts.document_cache,
            close,
        );
    }
}

impl<S: Deref<Target = Schema>> Drop for OwnedRequestHooks<S> {
    fn drop(&mut self) {
        self.apply_close(RequestClose::Cancel);
    }
}

// Short-lived stack guard that stays `Active` until disarmed at the end of
// `run_request_start`; boxing `RequestContext` would add a heap allocation per
// instrumented request.
#[expect(clippy::large_enum_variant)]
enum RequestStartState<'a> {
    Active {
        ctx: RequestContext<'a>,
        started: usize,
    },
    Disarmed,
}

/// Drop guard protecting the `on_request_start` loop itself: if instrumentation
/// `i` panics inside `on_request_start`, active instrumentations in `0..i`
/// receive `on_request_cancelled` in reverse order.
struct RequestStartGuard<'a> {
    state: RequestStartState<'a>,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    request_mask: u64,
}

impl<'a> RequestStartGuard<'a> {
    fn disarm(mut self) -> (RequestContext<'a>, usize) {
        match std::mem::replace(&mut self.state, RequestStartState::Disarmed) {
            RequestStartState::Active { ctx, started } => (ctx, started),
            RequestStartState::Disarmed => unreachable!("RequestStartGuard disarmed twice"),
        }
    }
}

impl Drop for RequestStartGuard<'_> {
    fn drop(&mut self) {
        if let RequestStartState::Active { ctx, started } =
            std::mem::replace(&mut self.state, RequestStartState::Disarmed)
        {
            close_started(
                &ctx,
                self.instrumentations,
                self.request_mask,
                started,
                RequestClose::Cancel,
            );
        }
    }
}

/// Close the hooks of `0..started` that returned `Continue` from
/// `on_request_start` (during the start loop: a panic there, or a
/// `RequestAction::Respond`).
fn close_started(
    ctx: &RequestContext<'_>,
    instrumentations: &[Arc<dyn Instrumentation>],
    request_mask: u64,
    started: usize,
    close: RequestClose<'_>,
) {
    close_request_hooks(
        ctx.schema,
        ctx.data.get(),
        ctx.extensions.get(),
        instrumentations,
        &ctx.states,
        started,
        |i| {
            ctx.states.is_active(i)
                && slot_has_phase(
                    instrumentations,
                    &RequestStates::EMPTY,
                    request_mask,
                    i,
                    InstrumentationPhases::REQUEST,
                )
        },
        DocumentCacheStatus::NotRun,
        close,
    );
}

/// Shared `on_request_start` loop + short-circuit closing logic for both owned
/// ([`start_request_mut`]) and borrowed ([`start_request_ref`]) requests.
fn run_request_start<'a>(
    ctx: RequestContext<'a>,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    request_mask: u64,
) -> Result<(RequestContext<'a>, usize), ExecutionResponse> {
    let total = instrumentations.len();
    let mut guard = RequestStartGuard {
        state: RequestStartState::Active { ctx, started: 0 },
        instrumentations,
        request_mask,
    };
    for i in 0..total {
        let RequestStartState::Active { ctx, started } = &mut guard.state else {
            unreachable!("guard stays Active across loop iterations");
        };
        if !slot_has_phase(
            instrumentations,
            &RequestStates::EMPTY,
            request_mask,
            i,
            InstrumentationPhases::REQUEST,
        ) {
            ctx.states.mark_active(i);
            *started = i + 1;
            continue;
        }
        ctx.index = i;
        match instrumentations[i].on_request_start(ctx) {
            RequestAction::Continue => {
                ctx.states.mark_active(i);
                *started = i + 1;
            }
            RequestAction::Skip => {
                *started = i + 1;
            }
            RequestAction::Respond(mut resp) => {
                // Disarm before closing so a panic inside `on_request_end`
                // doesn't double-close with `on_request_cancelled`.
                let (ctx, entered) = guard.disarm();
                // Commit-or-cancel gate, on the token the hooks left in `data`.
                if TimedExecuteTracker::new_parsing(ctx.data.get().get::<Cancellation>())
                    .abort_if_cancelled(&mut None)
                {
                    close_started(
                        &ctx,
                        instrumentations,
                        request_mask,
                        entered,
                        RequestClose::Cancel,
                    );
                    return Err(request_timeout_response());
                }
                close_started(
                    &ctx,
                    instrumentations,
                    request_mask,
                    entered,
                    RequestClose::Finish {
                        outcome: RequestOutcome::ShortCircuited,
                        response: Some(&mut resp),
                    },
                );
                return Err(resp);
            }
        }
    }
    Ok(guard.disarm())
}

/// Run `on_request_start` across `request`'s effective instrumentations for an
/// owned [`ExecutionRequest`]. Returns `Ok(started)` if none short-circuited
/// (with `states` recording which instrumentations are active), or
/// `Err(response)` if one short-circuited (after running `on_request_end` for
/// the active outer instrumentations that already entered).
pub(crate) fn start_request_mut(
    schema: &Schema,
    request: &mut ExecutionRequest,
    states: &mut RequestStates,
    request_mask: u64,
) -> Result<usize, ExecutionResponse> {
    // Borrow `request`'s instrumentation slice immutably alongside disjoint
    // mutable borrows of the remaining request fields so instrumentations stay
    // in place on `request` even if a hook panics and unwinds.
    let (instrumentations, ctx) = request.split_for_request_start(schema);
    let (ctx, entered) = run_request_start(ctx, instrumentations, request_mask)?;
    *states = ctx.states;
    Ok(entered)
}

/// Run `on_request_start` across `instrumentations` for a borrowed
/// [`ExecutionRequest`] (used by [`crate::execute_document`]).
pub(crate) fn start_request_ref<'a>(
    schema: &'a Schema,
    request: &'a ExecutionRequest,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    request_mask: u64,
) -> Result<(usize, RequestStates, RequestRefOverrides), ExecutionResponse> {
    let ctx = RequestContext::from_ref(schema, request, instrumentations.len());
    let (ctx, entered) = run_request_start(ctx, instrumentations, request_mask)?;
    let (states, overrides) = ctx.into_ref_parts();
    Ok((entered, states, overrides))
}

/// Run the parse hook chain (`on_parse_start` / `wrap_parse` / `on_parse_end`),
/// returning the parse result together with the index of the layer that vouched
/// for the final document as validated (`Some(idx)` iff `result.is_validated()`).
/// Document cache lookups are recorded in `document_cache` as they happen.
pub(crate) fn run_parse_chain<'a>(
    schema: &'a Schema,
    request: &'a ExecutionRequest,
    states: &'a RequestStates,
    parse_mask: u64,
    document_cache: &Cell<DocumentCacheStatus>,
) -> (ParseResult, Option<usize>) {
    let validation = Cell::new(ParseValidationState::Unvalidated);
    let ctx = ParseContext {
        schema,
        source: &request.query,
        operation_name: request.operation_name.as_deref(),
        data: &request.data,
        extensions: &request.extensions,
        request_state: None,
        parse_options: &request.parse_options,
    };
    let res = NextParse {
        instrumentations: request.effective_instrumentations(),
        states,
        index: 0,
        parse_mask,
        parse_options: &request.parse_options,
        validation: &validation,
        document_cache,
    }
    .run(ctx);
    let validated_by = validation.into_inner().validated_by();
    debug_assert_eq!(validated_by.is_some(), res.is_validated());
    (res, validated_by)
}

/// Run the validation hook chain (`on_validate_start` / `wrap_validate` /
/// `on_validate_end`). When `validated_by` is `Some(cache_idx)`, the built-in
/// validator and inner [`ValidationCacheability::DocumentOnly`] hooks are
/// skipped while outer and [`ValidationCacheability::PerRequest`] hooks still
/// run.
#[expect(clippy::too_many_arguments)]
pub(crate) fn run_validate_chain<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    document_arc: Option<&'a Arc<ast::Document>>,
    source: Option<&'a str>,
    operation_name: Option<&'a str>,
    data: &'a RequestData,
    extensions: &'a OrderedMap<String, Value>,
    max_depth: Option<usize>,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    validate_mask: u64,
    validated_by: Option<usize>,
) -> ValidateResult {
    let deferred_commits = crate::persisted::DeferredValidateCommits::default();
    let ctx = ValidateContext {
        schema,
        document,
        source,
        operation_name,
        data,
        extensions,
        document_arc,
        request_state: None,
        already_validated: validated_by.is_some(),
        max_depth,
        deferred_commits: &deferred_commits,
    };
    let result = NextValidate {
        instrumentations,
        states,
        index: 0,
        validate_mask,
        validated_by,
    }
    .run(ctx);
    deferred_commits.finish(result.is_ok());
    result
}

/// Run the subscribe hook chain (`wrap_subscribe`).
pub(crate) async fn run_subscribe_chain<F, Fut>(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    subscribe_mask: u64,
    ctx: SubscribeContext<'_>,
    base: F,
) -> Result<EventStream, ExecutionResponse>
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<EventStream, ExecutionResponse>> + Send,
{
    let mut base_holder = FnSubscribeBase(Some(base));
    NextSubscribe {
        instrumentations,
        states,
        index: 0,
        subscribe_mask,
        base: &mut base_holder,
    }
    .run(ctx)
    .await
}

/// Execute-level hook guard covering a contiguous slice `start_index..end_index`
/// of instrumentations. Constructing it enters nothing; each `enter(i)` runs
/// `on_execute_start` for `i`; `finish` runs `on_execute_end` in reverse order
/// `(start_index..end_index).rev()` and disarms; `Drop` runs
/// `on_execute_cancelled` in reverse order.
pub(crate) struct ExecuteHooksRange<'a> {
    pub(crate) info: ExecutionInfo<'a>,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    execute_mask: u64,
    start_index: usize,
    end_index: usize,
}

impl<'a> ExecuteHooksRange<'a> {
    pub(crate) fn new(
        info: ExecutionInfo<'a>,
        instrumentations: &'a [Arc<dyn Instrumentation>],
        states: &'a RequestStates,
        start_index: usize,
        execute_mask: u64,
    ) -> Self {
        Self {
            info,
            instrumentations,
            states,
            execute_mask,
            start_index,
            end_index: start_index,
        }
    }

    pub(crate) fn enter(&mut self, index: usize) {
        self.info.request_state = self.states.get(index);
        self.instrumentations[index].on_execute_start(&self.info);
        self.end_index = index + 1;
    }

    pub(crate) fn finish(self, response: &mut ExecutionResponse) {
        // Disarm first: `close_hooks` closes each hook exactly once even if
        // one of them panics.
        let mut this = std::mem::ManuallyDrop::new(self);
        this.close(CloseEvent::Finish, Some(response));
    }

    fn close(&mut self, event: CloseEvent, mut response: Option<&mut ExecutionResponse>) {
        let (start, end) = (self.start_index, self.end_index);
        self.end_index = start;
        let (insts, states, mask) = (self.instrumentations, self.states, self.execute_mask);
        let info = &mut self.info;
        close_hooks(event, (start..end).rev(), |i, how| {
            if !slot_has_phase(insts, states, mask, i, InstrumentationPhases::EXECUTE) {
                return;
            }
            info.request_state = states.get(i);
            match how {
                HookClose::End => {
                    if let Some(resp) = response.as_deref_mut() {
                        insts[i].on_execute_end(info, resp);
                    }
                }
                HookClose::Cancelled => insts[i].on_execute_cancelled(info),
            }
        });
    }
}

impl Drop for ExecuteHooksRange<'_> {
    fn drop(&mut self) {
        self.close(CloseEvent::Cancel, None);
    }
}

/// Run the execute hook chain (`on_execute_start` / `wrap_execute` /
/// `on_execute_end` / `on_execute_cancelled`) with zero `BoxFuture` allocation
/// when every instrumentation returns [`ExecuteAction::Continue`] or
/// [`ExecuteAction::Respond`], coordinated with cooperative [`Cancellation`]
/// via [`ExecuteCommit`](crate::executor::ExecuteCommit).
///
/// Returns [`ExecuteOutcome::Committed`] once the unit passed the commit gate
/// and completed `on_execute_end`, or [`ExecuteOutcome::TimedOut`] when
/// cooperative cancellation aborted before commit (cancelling all open execute
/// hooks via `on_execute_cancelled`).
pub(crate) async fn run_execute_chain<F, Fut>(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    execute_mask: u64,
    ctx: ExecuteContext<'_>,
    base: F,
) -> crate::executor::ExecuteOutcome
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = ExecutionResponse> + Send,
{
    let cancellation = ctx.info.data.get::<crate::timeout::Cancellation>();
    if let Some(cancel) = cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return crate::executor::ExecuteOutcome::TimedOut;
    }

    let commit = crate::executor::ExecuteCommit::new();
    let mut guard = ExecuteHooksRange::new(ctx.info, instrumentations, states, 0, execute_mask);
    let mut base_holder = FnExecuteBase(Some(base));
    {
        let mut inner_ctx = ctx;
        let mut base_ref: &mut dyn DynExecuteBase<'_> = &mut base_holder;
        let mut i = next_slot_with_phase(
            instrumentations,
            states,
            execute_mask,
            0,
            InstrumentationPhases::EXECUTE,
        );
        while i < instrumentations.len() {
            guard.enter(i);
            inner_ctx.info.request_state = states.get(i);
            let next = NextExecute {
                instrumentations,
                states,
                index: i + 1,
                execute_mask,
                base: base_ref,
                commit: &commit,
            };
            match instrumentations[i].wrap_execute(inner_ctx, next) {
                ExecuteAction::Continue(returned_ctx, returned_next) => {
                    inner_ctx = returned_ctx;
                    base_ref = returned_next.base;
                }
                ExecuteAction::Respond(resp) => {
                    return commit.settle_outer_guard(
                        cancellation,
                        guard,
                        crate::executor::ExecuteOutcome::Committed(resp),
                    );
                }
                ExecuteAction::Future(fut) => {
                    let resp = fut.await;
                    return commit.settle_outer_guard(
                        cancellation,
                        guard,
                        crate::executor::ExecuteOutcome::Committed(resp),
                    );
                }
            }
            // `wrap_execute` may have crossed the deadline: start neither the
            // next layer nor the base.
            if commit.abort_if_cancelled(cancellation) {
                return commit.settle_outer_guard(
                    cancellation,
                    guard,
                    crate::executor::ExecuteOutcome::TimedOut,
                );
            }
            i = next_slot_with_phase(
                instrumentations,
                states,
                execute_mask,
                i + 1,
                InstrumentationPhases::EXECUTE,
            );
        }
    }
    let f = base_holder
        .0
        .take()
        .expect("base closure not consumed when all wrappers continued");
    drop(base_holder);
    let resp = f().await;
    commit.settle_outer_guard(
        cancellation,
        guard,
        crate::executor::ExecuteOutcome::Committed(resp),
    )
}

/// Count the GraphQL field nesting depth of a response path (ignoring list
/// indices, matching [`MaxDepthInstrumentation`]: `{ a }` has depth 1,
/// `{ a { b } }` and `{ items { b } }` have depth 2).
#[inline]
pub(crate) fn field_depth_of_path(path: &[PathSegment]) -> usize {
    path.iter()
        .filter(|seg| matches!(seg, PathSegment::Field(_)))
        .count()
}

/// Dispatch decision for [`NextField::resolve`], pinned to `NextFieldDispatch`
/// in `spec/WrappedField.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextFieldDispatch {
    /// No remaining `FIELD` instrumentations at `>= index`: call `base.resolve(ctx)`
    /// directly with zero wrapper overhead.
    DirectBase,
    /// Remaining `FIELD` instrumentations have no `on_field_start`/`on_field_end`
    /// callbacks at `>= index`: run the layer eagerly (zero allocation on sync).
    EagerLayer,
    /// Remaining `FIELD` instrumentations have callbacks, no inner matching
    /// `FieldWrapper`, and `base.is_always_sync()`: run the layer eagerly so
    /// `on_field_start` and `on_field_end` both complete synchronously before
    /// returning a ready `ResolveFuture` (zero allocation, never leaks).
    EagerSyncLayer,
    /// Remaining `FIELD` instrumentations have callbacks and may suspend
    /// (custom resolver or inner matching `FieldWrapper`): defer
    /// `on_field_start` + resolution until first poll so dropping an unpolled
    /// `ResolveFuture` never leaks `on_field_start` without `on_field_end`.
    LazyAsyncLayer,
}

/// Pure decision table for [`NextField::resolve`] (`spec/WrappedField.tla`).
///
/// Pinned on all 8 `(has_remaining_field, has_inner_callbacks, inner_may_suspend)`
/// triples by `instrumentation::runners::tests::next_field_dispatch_agrees_with_spec_on_every_triple`.
#[inline]
pub(crate) const fn next_field_dispatch(
    has_remaining_field: bool,
    has_inner_callbacks: bool,
    inner_may_suspend: bool,
) -> NextFieldDispatch {
    match (has_remaining_field, has_inner_callbacks, inner_may_suspend) {
        (false, _, _) => NextFieldDispatch::DirectBase,
        (true, false, _) => NextFieldDispatch::EagerLayer,
        (true, true, false) => NextFieldDispatch::EagerSyncLayer,
        (true, true, true) => NextFieldDispatch::LazyAsyncLayer,
    }
}

/// Return `true` when any active `FIELD` instrumentation at slot `>= start_index`
/// exposes a [`crate::FieldWrapper`] whose `wraps_field` and `wraps_parent`
/// predicates both match.
#[expect(clippy::too_many_arguments)]
pub(super) fn has_matching_inner_wrapper(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_mask: u64,
    start_index: usize,
    parent_type: &ObjectType,
    field_def: &FieldDef,
    has_custom_resolver: bool,
    depth: usize,
    parent: &Value,
) -> bool {
    let total = instrumentations.len();
    let mut idx = next_slot_with_phase(
        instrumentations,
        states,
        field_mask,
        start_index,
        InstrumentationPhases::FIELD,
    );
    while idx < total {
        if instrumentations[idx].field_wrapper().is_some_and(|w| {
            w.wraps_field(parent_type, field_def, has_custom_resolver, depth)
                && w.wraps_parent(parent)
        }) {
            return true;
        }
        idx = next_slot_with_phase(
            instrumentations,
            states,
            field_mask,
            idx + 1,
            InstrumentationPhases::FIELD,
        );
    }
    false
}

/// Explicit outcome of entering one layer of the field-wrapper hook chain.
///
/// Makes `(Ready, Some(DeferredFieldEnds))` unrepresentable: synchronous
/// results always run their layer's `on_field_end` hooks before returning
/// [`FieldLayerStep::Ready`].
pub(crate) enum FieldLayerStep<'a> {
    /// Layer completed synchronously; all `on_field_start` hooks entered in
    /// this layer have already been paired with `on_field_end`.
    Ready(Result<ResolvedValue, crate::error::FieldError>),
    /// Layer suspended; `deferred` carries any `on_field_start` hooks from
    /// this layer whose `on_field_end` must fire when `fut` resolves.
    Pending {
        fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        deferred: Option<DeferredFieldEnds>,
    },
}

/// Deferred `on_field_end` state returned inside [`FieldLayerStep::Pending`]
/// when the outermost field wrapper (or underlying resolver) yields a
/// [`ResolveStep::Pending`], allowing the executor to run `on_field_end`
/// after awaiting without wrapping the future in an extra `Box::pin`.
pub(crate) struct DeferredFieldEnds {
    start_index: usize,
    entered_end: usize,
    field_states: crate::executor::InstStates,
}

impl DeferredFieldEnds {
    /// Wrap a full-range `InstStates::start` (covering `0..total`) as a
    /// [`DeferredFieldEnds`] when at least one `on_field_start` callback ran.
    #[inline]
    pub(crate) fn from_full_start(
        total: usize,
        field_states: crate::executor::InstStates,
    ) -> Option<Self> {
        if matches!(field_states, crate::executor::InstStates::None) {
            None
        } else {
            Some(Self {
                start_index: 0,
                entered_end: total,
                field_states,
            })
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn finish<'a>(
        self,
        instrumentations: &[Arc<dyn Instrumentation>],
        states: &'a RequestStates,
        field_cb_mask: u64,
        location: Option<SourceLocation>,
        execution_id: ExecutionId,
        parent_type: &'a ObjectType,
        field_def: &'a FieldDef,
        response_name: &'a str,
        has_custom_resolver: bool,
        path: &'a [PathSegment],
        data: &'a RequestData,
        local_context: &'a LocalContext,
        extensions: &'a OrderedMap<String, Value>,
        res: &Result<ResolvedValue, crate::error::FieldError>,
    ) {
        let mut end_ctx = FieldInstrumentationContext {
            execution_id,
            parent_type,
            field_def,
            response_name,
            path,
            has_custom_resolver,
            data,
            local_context,
            extensions,
            request_state: None,
        };
        match res {
            Ok(val) => self.field_states.end_range(
                instrumentations,
                field_cb_mask,
                states,
                self.start_index,
                self.entered_end,
                &mut end_ctx,
                Ok(&val.value),
            ),
            Err(err) => {
                let gql_err = err.clone().into_graphql_error(location, path.to_vec());
                self.field_states.end_range(
                    instrumentations,
                    field_cb_mask,
                    states,
                    self.start_index,
                    self.entered_end,
                    &mut end_ctx,
                    Err(&gql_err),
                );
            }
        }
    }
}

/// Borrowed state for a single layer in the field-wrapper hook chain.
pub(super) struct FieldLayer<'a> {
    pub(super) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(super) states: &'a RequestStates,
    pub(super) start_index: usize,
    pub(super) field_mask: u64,
    pub(super) field_cb_mask: u64,
    pub(super) location: Option<SourceLocation>,
    pub(super) base: &'a mut (dyn DynFieldBase + 'a),
}

#[expect(clippy::too_many_lines)]
fn run_field_layer_split<'a>(
    layer: FieldLayer<'a>,
    mut ctx: FieldWrapContext<'a>,
) -> FieldLayerStep<'a> {
    let FieldLayer {
        instrumentations,
        states,
        start_index,
        field_mask,
        field_cb_mask,
        location,
        base,
    } = layer;
    let mut idx = next_slot_with_phase(
        instrumentations,
        states,
        field_mask,
        start_index,
        InstrumentationPhases::FIELD,
    );
    let total = instrumentations.len();
    if idx >= total {
        return match base.resolve(ctx).into_step() {
            ResolveStep::Ready(res) => FieldLayerStep::Ready(res),
            ResolveStep::Pending(fut) => FieldLayerStep::Pending {
                fut,
                deferred: None,
            },
        };
    }

    if field_cb_mask == 0 && total <= 64 {
        let parent_type = ctx.resolve.parent_type;
        let parent = ctx.resolve.parent;
        let field_def = ctx.resolve.field_def;
        let has_custom_resolver = ctx.has_custom_resolver;
        let depth = field_depth_of_path(ctx.resolve.path);
        let fut = loop {
            let inst = &instrumentations[idx];
            if let Some(wrapper) = inst.field_wrapper().filter(|w| {
                w.wraps_field(parent_type, field_def, has_custom_resolver, depth)
                    && w.wraps_parent(parent)
            }) {
                ctx.request_state = states.get(idx);
                let next = NextField {
                    instrumentations,
                    states,
                    index: idx + 1,
                    field_mask,
                    field_cb_mask: 0,
                    location,
                    base,
                };
                break wrapper.wrap_field(ctx, next);
            }
            let next_idx = next_slot_with_phase(
                instrumentations,
                states,
                field_mask,
                idx + 1,
                InstrumentationPhases::FIELD,
            );
            if next_idx >= total {
                break base.resolve(ctx);
            }
            idx = next_idx;
        };
        return match fut.into_step() {
            ResolveStep::Ready(res) => FieldLayerStep::Ready(res),
            ResolveStep::Pending(fut) => FieldLayerStep::Pending {
                fut,
                deferred: None,
            },
        };
    }

    let execution_id = ctx.execution_id;
    let parent_type = ctx.resolve.parent_type;
    let parent = ctx.resolve.parent;
    let field_def = ctx.resolve.field_def;
    let response_name = ctx.response_name;
    let has_custom_resolver = ctx.has_custom_resolver;
    let path = ctx.resolve.path;
    let data = ctx.resolve.data;
    let local_context = ctx.resolve.local_context;
    let extensions = ctx.extensions;
    let depth = field_depth_of_path(path);

    let mut start_ctx = FieldInstrumentationContext {
        execution_id,
        parent_type,
        field_def,
        response_name,
        path,
        has_custom_resolver,
        data,
        local_context,
        extensions,
        request_state: None,
    };

    let mut field_states = crate::executor::InstStates::None;
    let entered_end;
    let fut = loop {
        let inst = &instrumentations[idx];
        let req_state = states.get(idx);
        if slot_has_field_callbacks(instrumentations, states, field_cb_mask, idx) {
            if matches!(field_states, crate::executor::InstStates::None) {
                field_states = crate::executor::InstStates::AllNone;
            }
            start_ctx.request_state = req_state;
            if let Some(state) = inst.on_field_start(&start_ctx) {
                field_states.push_state(idx, total, state);
            }
        }

        if let Some(wrapper) = inst.field_wrapper().filter(|w| {
            w.wraps_field(parent_type, field_def, has_custom_resolver, depth)
                && w.wraps_parent(parent)
        }) {
            entered_end = idx + 1;
            ctx.request_state = req_state;
            let next = NextField {
                instrumentations,
                states,
                index: idx + 1,
                field_mask,
                field_cb_mask,
                location,
                base,
            };
            break wrapper.wrap_field(ctx, next);
        }

        let next_idx = next_slot_with_phase(
            instrumentations,
            states,
            field_mask,
            idx + 1,
            InstrumentationPhases::FIELD,
        );
        if next_idx >= total {
            entered_end = idx + 1;
            break base.resolve(ctx);
        }
        idx = next_idx;
    };

    if matches!(field_states, crate::executor::InstStates::None) {
        return match fut.into_step() {
            ResolveStep::Ready(res) => FieldLayerStep::Ready(res),
            ResolveStep::Pending(fut) => FieldLayerStep::Pending {
                fut,
                deferred: None,
            },
        };
    }

    let deferred = DeferredFieldEnds {
        start_index,
        entered_end,
        field_states,
    };
    match fut.into_step() {
        ResolveStep::Ready(res) => {
            deferred.finish(
                instrumentations,
                states,
                field_cb_mask,
                location,
                execution_id,
                parent_type,
                field_def,
                response_name,
                has_custom_resolver,
                path,
                data,
                local_context,
                extensions,
                &res,
            );
            FieldLayerStep::Ready(res)
        }
        ResolveStep::Pending(fut) => FieldLayerStep::Pending {
            fut,
            deferred: Some(deferred),
        },
    }
}

/// Top-level entry into the field-wrapper hook chain. When the returned
/// [`FieldLayerStep`] is [`FieldLayerStep::Pending`] with `deferred: Some(_)`,
/// the caller must pass the resolved value to [`DeferredFieldEnds::finish`].
pub(crate) fn run_field_layer_root<'a>(
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    field_mask: u64,
    field_cb_mask: u64,
    location: Option<SourceLocation>,
    ctx: FieldWrapContext<'a>,
    base: &'a mut (dyn DynFieldBase + 'a),
) -> FieldLayerStep<'a> {
    run_field_layer_split(
        FieldLayer {
            instrumentations,
            states,
            start_index: 0,
            field_mask,
            field_cb_mask,
            location,
            base,
        },
        ctx,
    )
}

/// Run an inner field layer eagerly when no inner `on_field_start` can be
/// leaked across an unpolled pending `ResolveFuture` (either no inner field
/// callbacks exist, or the inner chain is statically synchronous).
pub(super) fn run_field_layer_eager<'a>(
    layer: FieldLayer<'a>,
    ctx: FieldWrapContext<'a>,
) -> ResolveFuture<'a> {
    match run_field_layer_split(layer, ctx) {
        FieldLayerStep::Ready(res) => ResolveFuture::ready(res),
        FieldLayerStep::Pending { fut, deferred } => {
            debug_assert!(
                deferred.is_none(),
                "eager inner field layer must never leave deferred on_field_end hooks"
            );
            ResolveFuture::pending_boxed(fut)
        }
    }
}

/// Run an inner field layer lazily inside an `async` future so inner
/// `on_field_start` hooks only fire once polled, and `on_field_end` runs inside
/// the same future without an extra `.map(...)` `Box::pin`.
pub(super) async fn run_field_layer_async<'a>(
    layer: FieldLayer<'a>,
    ctx: FieldWrapContext<'a>,
) -> Result<ResolvedValue, crate::error::FieldError> {
    let instrumentations = layer.instrumentations;
    let states = layer.states;
    let field_cb_mask = layer.field_cb_mask;
    let location = layer.location;
    let execution_id = ctx.execution_id;
    let parent_type = ctx.resolve.parent_type;
    let field_def = ctx.resolve.field_def;
    let response_name = ctx.response_name;
    let has_custom_resolver = ctx.has_custom_resolver;
    let path = ctx.resolve.path;
    let data = ctx.resolve.data;
    let local_context = ctx.resolve.local_context;
    let extensions = ctx.extensions;

    match run_field_layer_split(layer, ctx) {
        FieldLayerStep::Ready(res) => res,
        FieldLayerStep::Pending { fut, deferred } => {
            let res = fut.await;
            if let Some(deferred) = deferred {
                deferred.finish(
                    instrumentations,
                    states,
                    field_cb_mask,
                    location,
                    execution_id,
                    parent_type,
                    field_def,
                    response_name,
                    has_custom_resolver,
                    path,
                    data,
                    local_context,
                    extensions,
                    &res,
                );
            }
            res
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        HookOwnerAction, HookOwnerEvent, HookOwnerPhase, NextFieldDispatch, hook_owner_transition,
        next_field_dispatch,
    };

    /// Pins [`hook_owner_transition`] row-for-row against `OwnerTransition` in
    /// `crates/artemis-core/spec/HookClose.tla` across all 12 `(phase, event)` pairs.
    #[test]
    fn hook_owner_transition_agrees_with_spec_on_every_pair() {
        use HookOwnerAction as A;
        use HookOwnerEvent as E;
        use HookOwnerPhase as P;
        let expected = [
            (
                (P::SetupGuard, E::HandoffToOwned),
                (P::OwnedGuard, A::ArmOwnedGuard),
            ),
            (
                (P::SetupGuard, E::TransferToStream),
                (P::SetupGuard, A::Invalid),
            ),
            ((P::SetupGuard, E::Close), (P::Closed, A::CloseActiveGuard)),
            (
                (P::OwnedGuard, E::HandoffToOwned),
                (P::OwnedGuard, A::Invalid),
            ),
            (
                (P::OwnedGuard, E::TransferToStream),
                (P::StreamGuard, A::ArmStreamGuard),
            ),
            ((P::OwnedGuard, E::Close), (P::Closed, A::CloseActiveGuard)),
            (
                (P::StreamGuard, E::HandoffToOwned),
                (P::StreamGuard, A::Invalid),
            ),
            (
                (P::StreamGuard, E::TransferToStream),
                (P::StreamGuard, A::Invalid),
            ),
            ((P::StreamGuard, E::Close), (P::Closed, A::CloseActiveGuard)),
            ((P::Closed, E::HandoffToOwned), (P::Closed, A::Invalid)),
            ((P::Closed, E::TransferToStream), (P::Closed, A::Invalid)),
            ((P::Closed, E::Close), (P::Closed, A::Noop)),
        ];
        assert_eq!(expected.len(), 12);
        for ((phase, event), want) in expected {
            assert_eq!(
                hook_owner_transition(phase, event),
                want,
                "pair=({phase:?}, {event:?})"
            );
        }
    }

    /// Pins [`next_field_dispatch`] row-for-row against `NextFieldDispatch` in
    /// `crates/artemis-core/spec/WrappedField.tla` across all 8 input triples.
    #[test]
    fn next_field_dispatch_agrees_with_spec_on_every_triple() {
        use NextFieldDispatch as D;
        let expected = [
            ((false, false, false), D::DirectBase),
            ((false, false, true), D::DirectBase),
            ((false, true, false), D::DirectBase),
            ((false, true, true), D::DirectBase),
            ((true, false, false), D::EagerLayer),
            ((true, false, true), D::EagerLayer),
            ((true, true, false), D::EagerSyncLayer),
            ((true, true, true), D::LazyAsyncLayer),
        ];
        assert_eq!(expected.len(), 8);
        for ((rem, cbs, may_susp), want) in expected {
            assert_eq!(
                next_field_dispatch(rem, cbs, may_susp),
                want,
                "triple=({rem}, {cbs}, {may_susp})"
            );
        }
    }
}
