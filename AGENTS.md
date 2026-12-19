# Agent Guidelines

## Explicit State Machines (Banned Patterns)

Model every lifecycle, protocol driver, async task, and multi-phase pipeline as an explicit Rust state machine. Illegal states should fail to compile, not rely on comments or runtime checks.

### Banned Patterns & Required Replacements

1. **No coupled `bool` / `Option<T>` fields for phases.**
   - **Ban:** Structs where flags imply whether an `Option` is `Some` (e.g., `connected: bool`, `closed: bool`, `payload: Option<T>`, `error: Option<E>`) or where code calls `.unwrap()` / `.expect()` assuming another field guarantees presence.
   - **Instead:** Use a single `enum` where phase-specific data lives only on the variant that owns it (`enum State { AwaitingInit, Active { sub: Sub }, Closing { reason: CloseReason }, Closed }`).

2. **No wildcard `_ =>` catch-alls in state transitions.**
   - **Ban:** `match (state, event) { ... _ => {} }` or scattered `if self.is_ready` checks across methods—new states or events silently fall through.
   - **Instead:** Funnel transitions through one pure function (`fn transition(self, event: Event) -> (Self, Effects)` or `fn on_event(&mut self, event: Event) -> Action`) using nested single-enum `match` expressions (`match state { ... => match event { ... } }`) rather than tuple `match (state, event)`. List ignored/rejected pairs explicitly so `rustc` rejects any unhandled new state or event, and add `#[deny(clippy::wildcard_enum_match_arm)]` on transition functions (Clippy only enforces this lint on direct enum matches, not tuple matches).

3. **No state mutation split across `.await` points.**
   - **Ban:** Mutating half of a struct's fields before `.await` and the rest after, or assuming state did not change across an `.await`. Dropping a future mid-`.await` (e.g., via `tokio::select!` or task cancellation) leaves torn state.
   - **Instead:** Keep transitions synchronous and pure. Transition to an explicit in-flight variant *before* `.await`, run I/O outside locks, and feed the outcome back into `transition` as an event. Never hold a `Mutex`/`RwLock` guard across `.await`.

4. **No split atomics or multiple locks for one lifecycle.**
   - **Ban:** Coordinating one lifecycle across multiple `AtomicBool`s or separate `Mutex`es (e.g., `closing: AtomicBool` + `pending: Mutex<Vec<_>>`), which creates check-then-act races.
   - **Instead:** Keep the entire state `enum` behind a single synchronization boundary (`Mutex<State>` or a single owner task fed by an `mpsc` channel) so check + transition is atomic.

5. **No `done: bool` + `pending: Option<Fut>` in custom `Future` / `Stream` / `Sink` impls.**
   - **Ban:** Hand-rolled poll loops tracking progress with booleans and nullable futures/buffers.
   - **Instead:** Model the driver as an explicit state `enum` (`Idle`, `Polling(Fut)`, `Flushing`, `Done`) and advance via `std::mem::replace(&mut self.state, State::Done)` (or owned transitions) so polling after completion or reusing a consumed future is structurally impossible.

6. **No runtime-checked phase ordering when compile-time types fit.**
   - **Ban:** Multi-step pipelines or builders storing `Option<T>` fields and panicking or erroring at runtime with `"called before init"` / `"not validated"`.
   - **Instead:** Use distinct phase types consuming `self` (e.g., `ParsedDoc -> ValidatedDoc`) when the sequence is statically known; use a runtime `enum` when driven by external events.

7. **No stored derived flags or stringly-typed statuses.**
   - **Ban:** Storing `is_closed: bool` alongside a `State` enum, or representing finite states as `String` / `&'static str`.
   - **Instead:** Compute predicates as methods (`fn is_closed(&self) -> bool { matches!(self.state, State::Closed) }`) and use enums for finite states.

### Design & Test Gate for Stateful Code

- **Before writing code** for any protocol handler, subscription/stream driver, batcher/dataloader, or concurrent lifecycle, write down its **States**, **Events** (including hostile ones: duplicates, out-of-order frames, cancel/drop mid-`.await`, timeouts), **Transition table**, and **Invariants**.
- **Test hostile sequences**, not just happy paths: duplicate events, out-of-order arrivals, events in terminal states, and dropping futures mid-`.await`.
