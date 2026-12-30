//! The explicit lifecycle state machine for per-request dataloader scopes
//! ([`RequestScope`]), thread-local binding (`ACTIVE_SCOPE` / `SPARE_SCOPE`),
//! and scope recycling.
//!
//! Before this module the scope lifecycle was split across `OnceLock`,
//! `Arc::strong_count` (`Ordering::Relaxed`), two separate `thread_local!`
//! cells (`ACTIVE_SCOPE`, `SPARE_SCOPE`), `ScopeGuard { slot, prev, active }`,
//! `RecycleScope(Option<Arc<RequestScope>>)`, a `scope_in_data: bool` flag,
//! and LIFO drop-order coupling between local variables in `Server::execute`.
//! That design had four bugs modelled in `spec/RequestScope.tla`:
//!
//! 1. **TOCTOU & Relaxed ordering in `recycle_scope`**: checking
//!    `scope.is_unused()` before `Arc::strong_count(&scope) == 1` allowed a
//!    concurrent `Arc` holder to initialize `OnceLock` and drop its clone in
//!    between, putting an initialized scope into `SPARE_SCOPE` for a later
//!    request (and `strong_count` ignored `Weak` references and lacked Acquire
//!    synchronization).
//! 2. **Cross-server TLS bleed & poisoning**: `RequestScope` carried no owning
//!    server identity, so a direct `artemis_core::execute(server_b.schema(), ..)`
//!    while Server A's `ScopeGuard` was active read Server A's `ACTIVE_SCOPE`
//!    with Server B's loader index (bleeding loaders, poisoning an uninitialized
//!    scope, or panicking out of bounds).
//! 3. **Fragile LIFO drop-order coupling**: `Server::execute` relied on
//!    declaring `RecycleScope` before `fut` so `exec.dispatcher` dropped first.
//! 4. **TLS teardown panics**: `take_spare_scope`, `ScopeGuard::enter`, and
//!    `loader_at` called `.with(...)` instead of `.try_with(...)`, aborting
//!    the process if a request ran during thread-local destruction.
//!
//! The pure decision and transition tables below (`decide_storage`,
//! `transition_owner`, `decide_recycle`, `decide_lookup`) are model-checked by
//! `spec/RequestScope.tla`; no unit test compares them to it row by row, so
//! change both together.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use artemis_core::RequestData;

use crate::context::{ScopedLoaders, Shared};

/// Unique monotonic identity of a built [`crate::Server`]'s [`Shared`] state.
///
/// Every [`RequestScope`] records the `ServerId` it is currently bound to
/// (or [`ServerId::UNBOUND`] while sitting in the thread-local spare slot),
/// preventing cross-server loader bleed and uninitialized-scope poisoning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ServerId(u64);

impl ServerId {
    /// Sentinel for a recycled, unowned scope resting in the thread-local
    /// spare slot. Never matches any live server.
    pub(crate) const UNBOUND: Self = Self(0);

    /// Allocate a fresh, process-unique server identity (starting at 1).
    pub(crate) fn next() -> Self {
        static NEXT_SERVER_ID: AtomicU64 = AtomicU64::new(1);
        Self(NEXT_SERVER_ID.fetch_add(1, Ordering::Relaxed))
    }
}

/// Where a request's [`RequestScope`] is stored (`DecideStorage` in
/// `spec/RequestScope.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopeStorage {
    /// Server registers no dataloader factories: no scope, no dispatcher, no TLS.
    None,
    /// Stored in `RequestData` (subscriptions, incremental streams, per-event
    /// scopes, or `Server::execute` fallback when thread-local storage is
    /// already torn down).
    InData,
    /// Bound via poll-scoped thread-local [`ScopeOwner`] / [`ScopeGuard`] and
    /// recycled per thread when unused (`Server::execute` fast path).
    ThreadLocal,
}

/// Decide where a request's [`RequestScope`] lives (`DecideStorage` in
/// `spec/RequestScope.tla`).
#[inline]
pub(crate) const fn decide_storage(
    has_loaders: bool,
    prefer_in_data: bool,
    tls_alive: bool,
) -> ScopeStorage {
    if !has_loaders {
        ScopeStorage::None
    } else if prefer_in_data || !tls_alive {
        ScopeStorage::InData
    } else {
        ScopeStorage::ThreadLocal
    }
}

/// Lifecycle phase of a `Server::execute` request's [`ScopeOwner`]
/// (`OwnerPhases` in `spec/RequestScope.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopePhase {
    /// Between polls: the owner holds the request's `Arc<RequestScope>`.
    Idle,
    /// Inside a poll: the scope has been moved into `SCOPE_TLS.active` and a
    /// [`ScopeGuard`] holds the previous active scope.
    Active,
    /// Terminal: the scope has been released (recycled or dropped, or torn down
    /// with thread-local storage).
    Released,
}

/// Events advancing a [`ScopeOwner`] (`OwnerEvents` in `spec/RequestScope.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopeEvent {
    /// Poll entered and bound into live thread-local `ACTIVE_SCOPE`.
    EnterTlsOk,
    /// Poll entered while thread-local storage is already destroyed.
    EnterTlsDead,
    /// Poll exited (ready, pending, or panic unwind) with live TLS.
    LeaveTlsOk,
    /// Poll exited while thread-local storage is already destroyed.
    LeaveTlsDead,
    /// Execution future dropped; owner releases (recycles or drops) the scope.
    Release,
}

/// Pure transition table for [`ScopeOwner`] (`TransitionOwner` in
/// `spec/RequestScope.tla`). Returns `None` for invalid `(phase, event)` pairs.
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn transition_owner(phase: ScopePhase, event: ScopeEvent) -> Option<ScopePhase> {
    use ScopeEvent as E;
    use ScopePhase as P;
    Some(match phase {
        P::Idle => match event {
            E::EnterTlsOk => P::Active,
            E::EnterTlsDead => P::Idle,
            E::Release => P::Released,
            E::LeaveTlsOk | E::LeaveTlsDead => return None,
        },
        P::Active => match event {
            E::LeaveTlsOk => P::Idle,
            E::LeaveTlsDead => P::Released,
            E::EnterTlsOk | E::EnterTlsDead | E::Release => return None,
        },
        P::Released => match event {
            E::Release => P::Released,
            E::EnterTlsOk | E::EnterTlsDead | E::LeaveTlsOk | E::LeaveTlsDead => return None,
        },
    })
}

/// Outcome of attempting to recycle a released [`RequestScope`]
/// (`DecideRecycle` in `spec/RequestScope.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecycleAction {
    /// Unbind server owner and store in the current thread's spare slot.
    StoreSpare,
    /// Drop the scope (shared, already initialized, or TLS destroyed).
    Drop,
}

/// Decide whether a released [`RequestScope`] may enter `SPARE_SCOPE`
/// (`DecideRecycle` in `spec/RequestScope.tla`).
///
/// Callers MUST establish `unique` via [`Arc::get_mut`] (Acquire ordering,
/// proving `strong_count == 1 && weak_count == 0`) **before** reading `unused`
/// via `&mut RequestScope`.
#[inline]
pub(crate) const fn decide_recycle(unique: bool, unused: bool, tls_alive: bool) -> RecycleAction {
    if unique && unused && tls_alive {
        RecycleAction::StoreSpare
    } else {
        RecycleAction::Drop
    }
}

/// Whether a scope slot (`RequestData` or `ACTIVE_SCOPE`) holds a scope
/// belonging to the requesting server (`ScopeMatch` in `spec/RequestScope.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopeMatch {
    /// Slot is empty (or TLS is destroyed).
    Absent,
    /// Slot holds a scope owned by a different server (or `ServerId::UNBOUND`).
    Foreign,
    /// Slot holds a scope owned by the requesting server.
    Owned,
}

/// Which scope [`loader_at`](crate::context) reads from (`DecideLookup` in
/// `spec/RequestScope.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LookupSource {
    /// Use the scope stored in `RequestData`.
    RequestData,
    /// Use the scope bound in thread-local `ACTIVE_SCOPE`.
    ActiveTls,
    /// No matching scope is available: return missing-loader error.
    Missing,
}

/// Decide which scope serves a dataloader lookup (`DecideLookup` in
/// `spec/RequestScope.tla`).
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn decide_lookup(
    data_match: ScopeMatch,
    active_match: ScopeMatch,
) -> LookupSource {
    match data_match {
        ScopeMatch::Owned => match active_match {
            ScopeMatch::Absent | ScopeMatch::Foreign | ScopeMatch::Owned => {
                LookupSource::RequestData
            }
        },
        ScopeMatch::Absent | ScopeMatch::Foreign => match active_match {
            ScopeMatch::Owned => LookupSource::ActiveTls,
            ScopeMatch::Absent | ScopeMatch::Foreign => LookupSource::Missing,
        },
    }
}

/// Per-request dataloader scope and [`artemis_core::BatchDispatcher`].
///
/// The loader instances are instantiated lazily on the first [`crate::Ctx::loader`]
/// or [`crate::EntityCtx::loader`] call so requests and subscription events that
/// touch no dataloader pay zero loader allocations, and idle subscriptions whose
/// subscribe resolver uses no loader retain none.
///
/// Every scope records its owning [`ServerId`] so a scope active in TLS or
/// attached to `RequestData` can never bleed into or be poisoned by a different
/// server.
pub(crate) struct RequestScope {
    owner: ServerId,
    pub(crate) loaders: OnceLock<ScopedLoaders>,
}

impl RequestScope {
    #[inline]
    pub(crate) const fn new(owner: ServerId) -> Self {
        Self {
            owner,
            loaders: OnceLock::new(),
        }
    }

    #[inline]
    pub(crate) const fn matches_server(&self, server: ServerId) -> bool {
        self.owner.0 == server.0 && server.0 != ServerId::UNBOUND.0
    }

    /// Classify this scope against `server` for [`decide_lookup`].
    #[inline]
    pub(crate) const fn match_server(&self, server: ServerId) -> ScopeMatch {
        if self.matches_server(server) {
            ScopeMatch::Owned
        } else {
            ScopeMatch::Foreign
        }
    }

    /// Non-atomic unused check requiring exclusive `&mut self` (obtained from
    /// [`Arc::get_mut`]), structurally eliminating the TOCTOU window.
    #[inline]
    pub(crate) fn is_unused_mut(&mut self) -> bool {
        self.loaders.get_mut().is_none()
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn is_unused(&self) -> bool {
        self.loaders.get().is_none()
    }

    #[inline]
    fn rebind_owner(&mut self, owner: ServerId) {
        debug_assert!(self.is_unused_mut());
        self.owner = owner;
    }

    #[inline]
    fn unbind_for_spare(&mut self) {
        debug_assert!(self.is_unused_mut());
        self.owner = ServerId::UNBOUND;
    }

    #[inline]
    pub(crate) fn loaders_if_init(&self) -> Option<&ScopedLoaders> {
        self.loaders.get()
    }

    #[inline]
    pub(crate) fn loaders(&self, shared: &Shared, data: &RequestData) -> &ScopedLoaders {
        if let Some(loaders) = self.loaders.get() {
            return loaders;
        }
        self.init_loaders_cold(shared, data)
    }

    #[cold]
    #[inline(never)]
    fn init_loaders_cold(&self, shared: &Shared, data: &RequestData) -> &ScopedLoaders {
        self.loaders.get_or_init(|| shared.new_scoped_loaders(data))
    }
}

/// Combined thread-local state so `active` and `spare` always share a single
/// TLS destructor lifecycle and lookup.
struct ThreadScopeTls {
    active: RefCell<Option<Arc<RequestScope>>>,
    spare: Cell<Option<Arc<RequestScope>>>,
}

impl ThreadScopeTls {
    const fn new() -> Self {
        Self {
            active: RefCell::new(None),
            spare: Cell::new(None),
        }
    }
}

thread_local! {
    static SCOPE_TLS: ThreadScopeTls = const { ThreadScopeTls::new() };
}

/// Acquired request scope paired with its chosen storage location
/// (`DecideStorage` in `spec/RequestScope.tla`), making impossible combinations
/// like `(None, ThreadLocal)` unrepresentable.
pub(crate) enum AcquiredScope {
    /// Server has no dataloaders registered.
    None,
    /// Scope must be placed in `RequestData`.
    InData(Arc<RequestScope>),
    /// Scope is owned by `ScopeOwner` and bound to thread-local `ACTIVE_SCOPE`.
    ThreadLocal(Arc<RequestScope>),
}

/// Acquire a [`RequestScope`] (if any) and decide its storage for a request
/// (`DecideStorage` in `spec/RequestScope.tla`).
///
/// When `has_loaders` is `true`, `prefer_in_data` is `false`, and TLS is live,
/// pops an unused recycled scope from the current thread's spare slot
/// (re-verifying exclusivity + unusedness via [`Arc::get_mut`] and rebinding
/// `owner`), or allocates a fresh scope, and returns
/// [`AcquiredScope::ThreadLocal`]. When TLS is already torn down, falls back to
/// [`AcquiredScope::InData`] so the request still executes with dataloaders and
/// never panics.
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn acquire_scope(
    has_loaders: bool,
    prefer_in_data: bool,
    owner: ServerId,
) -> AcquiredScope {
    if !has_loaders {
        debug_assert_eq!(
            decide_storage(false, prefer_in_data, true),
            ScopeStorage::None
        );
        return AcquiredScope::None;
    }
    if prefer_in_data {
        debug_assert_eq!(decide_storage(true, true, true), ScopeStorage::InData);
        return AcquiredScope::InData(Arc::new(RequestScope::new(owner)));
    }
    let (scope, tls_alive) = match SCOPE_TLS.try_with(|tls| tls.spare.take()) {
        Ok(Some(mut scope)) => {
            let scope = if let Some(scope_mut) = Arc::get_mut(&mut scope)
                && scope_mut.is_unused_mut()
            {
                scope_mut.rebind_owner(owner);
                scope
            } else {
                Arc::new(RequestScope::new(owner))
            };
            (scope, true)
        }
        Ok(None) => (Arc::new(RequestScope::new(owner)), true),
        Err(_) => (Arc::new(RequestScope::new(owner)), false),
    };
    match decide_storage(true, false, tls_alive) {
        ScopeStorage::None => AcquiredScope::None,
        ScopeStorage::InData => AcquiredScope::InData(scope),
        ScopeStorage::ThreadLocal => AcquiredScope::ThreadLocal(scope),
    }
}

/// Return an unused, uniquely owned [`RequestScope`] to the current thread's
/// spare slot.
///
/// Checks uniqueness FIRST with [`Arc::get_mut`] (Acquire ordering, proving
/// `strong_count == 1 && weak_count == 0`), and only then inspects
/// `OnceLock::get_mut().is_none()` under exclusive `&mut` access.
#[inline]
pub(crate) fn recycle_scope(mut scope: Arc<RequestScope>) {
    let Some(scope_mut) = Arc::get_mut(&mut scope) else {
        return;
    };
    let unused = scope_mut.is_unused_mut();
    if decide_recycle(true, unused, true) == RecycleAction::StoreSpare {
        scope_mut.unbind_for_spare();
        let _ = SCOPE_TLS.try_with(|tls| {
            tls.spare.set(Some(scope));
        });
    }
}

/// Inspect the current thread's active scope without panicking if TLS is torn
/// down, classifying it against `server` as a [`ScopeMatch`] for
/// [`decide_lookup`]. Returns `None` if TLS is unavailable.
#[inline]
pub(crate) fn with_active_scope<R>(
    server: ServerId,
    f: impl FnOnce(ScopeMatch, Option<&Arc<RequestScope>>) -> R,
) -> Option<R> {
    SCOPE_TLS
        .try_with(|tls| {
            let borrow = tls.active.borrow();
            let active_match = borrow
                .as_ref()
                .map_or(ScopeMatch::Absent, |s| s.match_server(server));
            f(active_match, borrow.as_ref())
        })
        .ok()
}

/// Runtime state held by [`ScopeOwner`] (mirrors [`ScopePhase`]).
enum OwnerState {
    Idle(Arc<RequestScope>),
    Active,
    Released,
}

impl OwnerState {
    #[inline]
    const fn phase(&self) -> ScopePhase {
        match self {
            Self::Idle(_) => ScopePhase::Idle,
            Self::Active => ScopePhase::Active,
            Self::Released => ScopePhase::Released,
        }
    }
}

/// Runtime state held by [`ScopeGuard`].
enum GuardState {
    Bound { prev: Option<Arc<RequestScope>> },
    NoOp,
}

/// Owns a [`crate::Server::execute`] request's thread-local [`RequestScope`]
/// across polls and recycles it on release when unused and uniquely owned.
pub(crate) struct ScopeOwner {
    state: OwnerState,
}

impl ScopeOwner {
    #[inline]
    pub(crate) const fn new(scope: Arc<RequestScope>) -> Self {
        Self {
            state: OwnerState::Idle(scope),
        }
    }

    /// Bind this request's scope into `SCOPE_TLS.active` for one poll without
    /// `Arc` refcount traffic. Never panics during TLS teardown.
    #[inline]
    pub(crate) fn enter(&mut self) -> ScopeGuard<'_> {
        let prev_state = std::mem::replace(&mut self.state, OwnerState::Active);
        let OwnerState::Idle(scope) = prev_state else {
            self.state = prev_state;
            return ScopeGuard {
                owner: self,
                guard: GuardState::NoOp,
            };
        };
        let mut current = Some(scope);
        if let Ok(prev) =
            SCOPE_TLS.try_with(|tls| tls.active.borrow_mut().replace(current.take().unwrap()))
        {
            debug_assert_eq!(
                transition_owner(ScopePhase::Idle, ScopeEvent::EnterTlsOk),
                Some(self.state.phase())
            );
            ScopeGuard {
                owner: self,
                guard: GuardState::Bound { prev },
            }
        } else {
            // TLS is destroyed: preserve the scope in `Idle` and return a
            // no-op guard (transition: Idle + EnterTlsDead -> Idle).
            self.state = current.map_or(OwnerState::Released, OwnerState::Idle);
            debug_assert_eq!(
                transition_owner(ScopePhase::Idle, ScopeEvent::EnterTlsDead),
                Some(self.state.phase())
            );
            ScopeGuard {
                owner: self,
                guard: GuardState::NoOp,
            }
        }
    }

    /// Explicitly release the scope (attempting to recycle it if unused and
    /// uniquely owned). Idempotent once [`ScopePhase::Released`].
    #[inline]
    pub(crate) fn finish(&mut self) {
        let prev_phase = self.state.phase();
        let prev = std::mem::replace(&mut self.state, OwnerState::Released);
        debug_assert_eq!(
            transition_owner(prev_phase, ScopeEvent::Release),
            Some(ScopePhase::Released)
        );
        if let OwnerState::Idle(scope) = prev {
            recycle_scope(scope);
        }
    }
}

impl Drop for ScopeOwner {
    #[inline]
    fn drop(&mut self) {
        self.finish();
    }
}

/// Poll-scoped RAII guard binding an executing request's [`RequestScope`] to
/// `SCOPE_TLS.active` and restoring the previous scope on drop or panic unwind.
pub(crate) struct ScopeGuard<'a> {
    owner: &'a mut ScopeOwner,
    guard: GuardState,
}

impl Drop for ScopeGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        let GuardState::Bound { mut prev } = std::mem::replace(&mut self.guard, GuardState::NoOp)
        else {
            return;
        };
        let restored =
            SCOPE_TLS.try_with(|tls| std::mem::replace(&mut *tls.active.borrow_mut(), prev.take()));
        if let Ok(Some(current)) = restored {
            self.owner.state = OwnerState::Idle(current);
            debug_assert_eq!(
                transition_owner(ScopePhase::Active, ScopeEvent::LeaveTlsOk),
                Some(self.owner.state.phase())
            );
        } else {
            self.owner.state = OwnerState::Released;
            debug_assert_eq!(
                transition_owner(ScopePhase::Active, ScopeEvent::LeaveTlsDead),
                Some(self.owner.state.phase())
            );
        }
    }
}

/// Drive `$future` with `$scope` bound to thread-local `ACTIVE_SCOPE` on every
/// poll, structurally guaranteeing `$future` (and its `exec.dispatcher` `Arc`)
/// is dropped **before** [`ScopeOwner::finish`] attempts to recycle `$scope`
/// on normal completion, cancellation, or panic unwind.
///
/// Expanded inline as a macro (rather than an `async fn` taking `F` by value
/// and re-pinning it with `pin!`) so rustc stores only a single copy of
/// `$future` in the enclosing async state machine instead of duplicating it.
macro_rules! run_scoped {
    ($scope:expr, $future:expr) => {{
        let mut owner = ($scope).map($crate::scope::ScopeOwner::new);
        let output = {
            let mut fut = std::pin::pin!($future);
            std::future::poll_fn(|cx| {
                let _guard = owner.as_mut().map($crate::scope::ScopeOwner::enter);
                fut.as_mut().poll(cx)
            })
            .await
        };
        // `fut` was dropped at the end of the inner block, releasing
        // `exec.dispatcher`'s `Arc` before `owner.finish()` checks uniqueness.
        if let Some(mut owner) = owner {
            owner.finish();
        }
        output
    }};
}
pub(crate) use run_scoped;
