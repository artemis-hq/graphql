//! The differential harness: one request, run on the fast paths and on the
//! general incremental executor (`IncrementalPathProbe::force_general`),
//! under a deterministic, manually driven schedule.
//!
//! Resolvers wait on a logical [`World`] clock, not on a runtime: the
//! driver polls the response stream with a no-op waker and, when it is
//! pending, advances the clock by one tick (`Mode::Eager`) or has already
//! released everything before the first poll (`Mode::Lazy`). Both paths
//! therefore see exactly the same schedule, and payload grouping is a
//! deterministic function of it.
//!
//! Data drives behaviour (the resolvers read their own field from the
//! parent object):
//!
//! - `{"$err": "msg"}`: the resolver fails (an object for a field without a
//!   resolver: a wrong-shaped value); `"$ext"` adds an extension.
//! - `{"$at": t, "$v": v}`: an async resolver resolves `v` at tick `t`
//!   (a sync resolver ignores `t`); in an async list, the item arrives at
//!   tick `t`.
//! - An async list's entry `{"$err": "msg"}` is a source error; an async
//!   list given as `{"$list": [...], "$end": t}` ends at tick `t`.

#![allow(dead_code, unreachable_pub)]

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use artemis_core::incremental::__private::{FastPath, IncrementalPathProbe};
use artemis_core::incremental::{ItemStream, item_stream};
use artemis_core::{
    ExecutionRequest, ExecutionResponse, FieldError, FieldInstrumentationContext, Instrumentation,
    InstrumentationPhases, ObjectField, OrderedMap, ResolveContext, ScalarCoercer, Schema,
    SchemaBuilder, Stream, TypedObject, Value,
};

/// Ticks after which a run is declared stuck.
const MAX_TICKS: usize = 200;

/// Logical time and liveness accounting of one run.
#[derive(Clone, Default)]
pub struct World {
    clock: Arc<AtomicUsize>,
    /// Resolver futures and item streams currently alive.
    live: Arc<AtomicIsize>,
    /// Resolver calls (field resolvers and list streams).
    calls: Arc<AtomicUsize>,
    /// When `true`, resolvers rebuild returned objects through [`Value::object`]
    /// so every resolved value is a fresh uniquely-owned `SharedSlice` (or
    /// `Hashed` when `> 12` fields).
    reshape_resolver_outputs: bool,
}

impl World {
    pub fn with_reshape(reshape_resolver_outputs: bool) -> Self {
        Self {
            reshape_resolver_outputs,
            ..Self::default()
        }
    }

    fn maybe_reshape(&self, v: Value) -> Value {
        if self.reshape_resolver_outputs {
            reshape(&v)
        } else {
            v
        }
    }

    fn now(&self) -> usize {
        self.clock.load(Ordering::SeqCst)
    }

    fn guard(&self) -> Live {
        self.live.fetch_add(1, Ordering::SeqCst);
        Live(Arc::clone(&self.live))
    }

    pub fn live(&self) -> isize {
        self.live.load(Ordering::SeqCst)
    }

    /// Release everything (the clock jumps past every `$at`).
    pub fn release_all(&self) {
        self.clock.store(MAX_TICKS / 2, Ordering::SeqCst);
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// Advance the clock by one tick.
    pub fn tick(&self) {
        self.clock.fetch_add(1, Ordering::SeqCst);
    }

    pub fn now_tick(&self) -> usize {
        self.now()
    }
}

/// Counts one live resolver future or item stream until dropped.
struct Live(Arc<AtomicIsize>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Ready once the clock reaches `at`.
struct Gate {
    world: World,
    at: usize,
    _live: Live,
}

impl Future for Gate {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if self.world.now() >= self.at {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// No-op field-callback instrumentation that forces `execute` onto the
/// general path (`has_field_callbacks == true`) as a differential reference.
pub struct NoopFieldCallbacks;

impl Instrumentation for NoopFieldCallbacks {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn Any + Send>> {
        None
    }
}

/// Dynamic [`TypedObject`] backed by an [`OrderedMap`] for differential testing
/// of `Value::Typed` parents against `Value::Object` shapes.
pub struct DynamicTypedObject {
    type_name: &'static str,
    fields: OrderedMap<String, Value>,
}

impl DynamicTypedObject {
    pub fn into_arc(
        type_name: &'static str,
        fields: OrderedMap<String, Value>,
    ) -> Arc<dyn TypedObject> {
        Arc::new(Self { type_name, fields })
    }
}

impl TypedObject for DynamicTypedObject {
    fn type_name(&self) -> &'static str {
        self.type_name
    }

    fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        self.fields.get(name).map(ObjectField::Value)
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        self.fields.clone()
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

fn str_of(v: &Value) -> Option<&str> {
    match v {
        Value::String(s) => Some(s.as_str()),
        _ => None,
    }
}

fn obj_get<'v>(v: &'v Value, key: &str) -> Option<&'v Value> {
    match v {
        Value::Object(map) => map.get(key),
        _ => None,
    }
}

fn parent_field_owned(v: &Value, key: &str) -> Value {
    match v {
        Value::Object(map) => map.get(key).cloned().unwrap_or(Value::Null),
        Value::Typed(obj) => obj.field(key).map_or(Value::Null, ObjectField::into_value),
        _ => Value::Null,
    }
}

/// Deep-rebuild every object through [`Value::object`] (producing fresh
/// `SharedSlice` / `Hashed` maps instead of JSON-decoded `Linear` maps).
pub fn reshape(v: &Value) -> Value {
    match v {
        Value::Object(map) => {
            let pairs: Vec<(String, Value)> =
                map.iter().map(|(k, v)| (k.clone(), reshape(v))).collect();
            Value::object(pairs)
        }
        Value::List(items) => Value::List(items.iter().map(reshape).collect()),
        other => other.clone(),
    }
}

/// `{"$err": msg}` as a field error, anything else as the value.
pub fn interpret(v: Value) -> Result<Value, FieldError> {
    if let Some(msg) = obj_get(&v, "$err").and_then(str_of) {
        let mut err = FieldError::new(msg);
        if let Some(ext) = obj_get(&v, "$ext") {
            err = err.with_extension("detail", ext.clone());
        }
        return Err(err);
    }
    Ok(v)
}

/// `(tick, value)` of a possibly delayed value.
fn delayed(v: Value) -> (usize, Value) {
    if let Some(Value::Int(t)) = obj_get(&v, "$at") {
        let t = usize::try_from(*t).unwrap_or(0);
        let inner = obj_get(&v, "$v").cloned().unwrap_or(Value::Null);
        return (t, inner);
    }
    (0, v)
}

fn own_value(ctx: &ResolveContext<'_>) -> Value {
    parent_field_owned(ctx.parent, &ctx.field_def.name)
}

fn world(ctx: &ResolveContext<'_>) -> World {
    ctx.data_opt::<World>()
        .cloned()
        .expect("every request has a World")
}

/// An async list's items, gated by the clock.
struct GatedItems {
    world: World,
    entries: VecDeque<Value>,
    end_at: usize,
    _live: Live,
}

impl Stream for GatedItems {
    type Item = Result<Value, FieldError>;
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let now = self.world.now();
        let Some(front) = self.entries.front() else {
            return if now >= self.end_at {
                Poll::Ready(None)
            } else {
                Poll::Pending
            };
        };
        let (at, _) = delayed(front.clone());
        if now < at {
            return Poll::Pending;
        }
        let entry = self.entries.pop_front().expect("checked");
        let (_, v) = delayed(entry);
        Poll::Ready(Some(interpret(v).map(|val| self.world.maybe_reshape(val))))
    }
}

fn items_of(world: World, v: Value) -> Result<ItemStream, FieldError> {
    let v = interpret(v)?;
    let (entries, end_at) = match v {
        Value::List(items) => (items, 0),
        Value::Object(ref map) if map.get("$list").is_some() => {
            let items = match map.get("$list") {
                Some(Value::List(items)) => items.clone(),
                _ => Vec::new(),
            };
            let end = match map.get("$end") {
                Some(Value::Int(t)) => usize::try_from(*t).unwrap_or(0),
                _ => 0,
            };
            (items, end)
        }
        _ => (Vec::new(), 0),
    };
    let live = world.guard();
    Ok(item_stream(GatedItems {
        world,
        entries: entries.into(),
        end_at,
        _live: live,
    }))
}

/// How a field is resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Read from the parent object (no resolver).
    Plain,
    /// A synchronous resolver.
    Sync,
    /// An async resolver waiting for its `$at` tick.
    Async,
    /// An async list (`ListStreamResolver`).
    AsyncList,
}

/// Register `kind` for `type_name.field_name`.
pub fn wire(
    builder: SchemaBuilder,
    type_name: &str,
    field_name: &str,
    kind: Kind,
) -> SchemaBuilder {
    match kind {
        Kind::Plain => builder,
        Kind::Sync => builder.sync_resolver(type_name, field_name, |ctx| {
            let w = world(&ctx);
            w.calls.fetch_add(1, Ordering::SeqCst);
            let (_, v) = delayed(own_value(&ctx));
            interpret(v).map(|val| w.maybe_reshape(val))
        }),
        Kind::Async => builder.async_resolver(type_name, field_name, |ctx| {
            let w = world(&ctx);
            w.calls.fetch_add(1, Ordering::SeqCst);
            let (at, v) = delayed(own_value(&ctx));
            let gate = Gate::new(w.clone(), at);
            async move {
                gate.await;
                interpret(v).map(|val| w.maybe_reshape(val))
            }
        }),
        Kind::AsyncList => builder.sync_list_stream(type_name, field_name, |ctx| {
            let w = world(&ctx);
            w.calls.fetch_add(1, Ordering::SeqCst);
            items_of(w, own_value(&ctx))
        }),
    }
}

impl Gate {
    fn new(world: World, at: usize) -> Self {
        let live = world.guard();
        Self {
            world,
            at,
            _live: live,
        }
    }
}

/// `Upper`: strings upper-cased; anything else fails with an extension.
pub struct UpperCoercer;

impl ScalarCoercer for UpperCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        match value {
            Value::String(s) => Ok(Value::from(s.to_uppercase())),
            other => Err(FieldError::new("Upper cannot represent a non-string")
                .with_extension("got", Value::from(format!("{other:?}")))),
        }
    }
    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

/// How the consumer polls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Poll whenever possible; time advances only while the stream waits.
    Eager,
    /// Release everything, then poll.
    Lazy,
}

/// Everything observable about one run.
#[derive(Debug, PartialEq, Eq)]
pub struct Trace {
    /// Each payload rendered (JSON, then `Debug`: key order, `Int`/`Float`,
    /// errors with locations and extensions), or the request error.
    pub payloads: Result<Vec<String>, String>,
    /// Live resolver futures and item streams after each payload.
    pub live_after: Vec<isize>,
    /// Resolver calls.
    pub calls: usize,
    /// Live futures and streams once the response stream is gone.
    pub live_at_end: isize,
    /// Ticks the run took.
    pub ticks: usize,
}

pub fn render(r: &ExecutionResponse) -> String {
    format!("{}\n      {:?}", r.to_json_string(), r)
}

fn noop_cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

pub fn block_on<F: Future>(fut: F, world: &World) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let mut cx = noop_cx();
    loop {
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return out;
        }
        world.clock.fetch_add(1, Ordering::SeqCst);
        assert!(world.now() < MAX_TICKS, "request preparation is stuck");
    }
}

/// A request for one run.
#[derive(Clone)]
pub struct Case {
    pub query: String,
    pub variables: OrderedMap<String, Value>,
    pub root: Value,
    pub operation_name: Option<String>,
    pub validate: bool,
}

impl Case {
    pub fn new(query: &str, root: &str) -> Self {
        Self {
            query: query.to_owned(),
            variables: OrderedMap::new(),
            root: Value::from_json(root).expect("valid root JSON"),
            operation_name: None,
            validate: true,
        }
    }

    pub fn var(mut self, name: &str, value: Value) -> Self {
        self.variables.insert(name.to_owned(), value);
        self
    }

    pub fn op(mut self, name: &str) -> Self {
        self.operation_name = Some(name.to_owned());
        self
    }

    pub fn request(&self, world: &World) -> ExecutionRequest {
        let mut request = ExecutionRequest::new(self.query.clone());
        request.variables = self.variables.clone();
        request.root_value = self.root.clone();
        request.operation_name.clone_from(&self.operation_name);
        request.validate = self.validate;
        request.data.insert(world.clone());
        request
    }
}

/// Run `case` once; `stop_after` drops the response stream after that many
/// payloads.
pub fn run(
    schema: &Schema,
    case: &Case,
    force_general: bool,
    mode: Mode,
    stop_after: Option<usize>,
) -> (Trace, Arc<IncrementalPathProbe>) {
    run_shaped(schema, case, force_general, mode, stop_after, false)
}

/// Like [`run`], with optional reshaping of resolver outputs through
/// [`Value::object`].
pub fn run_shaped(
    schema: &Schema,
    case: &Case,
    force_general: bool,
    mode: Mode,
    stop_after: Option<usize>,
    reshape_resolver_outputs: bool,
) -> (Trace, Arc<IncrementalPathProbe>) {
    let world = World::with_reshape(reshape_resolver_outputs);
    if mode == Mode::Lazy {
        world.clock.store(MAX_TICKS / 2, Ordering::SeqCst);
    }
    let probe = Arc::new(if force_general {
        IncrementalPathProbe::force_general()
    } else {
        IncrementalPathProbe::observe()
    });
    let mut request = case.request(&world);
    request.data.insert_arc(Arc::clone(&probe));
    let result = block_on(artemis_core::execute_incremental(schema, request), &world);
    let mut live_after = Vec::new();
    let payloads = match result {
        Err(response) => Err(render(&response)),
        Ok(mut stream) => {
            let mut cx = noop_cx();
            let mut out = Vec::new();
            loop {
                if stop_after.is_some_and(|n| out.len() >= n) {
                    break;
                }
                match Pin::new(&mut stream).poll_next(&mut cx) {
                    Poll::Ready(Some(payload)) => {
                        out.push(render(&payload));
                        live_after.push(world.live());
                    }
                    Poll::Ready(None) => break,
                    Poll::Pending => {
                        world.clock.fetch_add(1, Ordering::SeqCst);
                        if world.now() >= MAX_TICKS {
                            out.push("<stuck>".to_owned());
                            break;
                        }
                    }
                }
            }
            drop(stream);
            Ok(out)
        }
    };
    let trace = Trace {
        payloads,
        live_after,
        calls: world.calls(),
        live_at_end: world.live(),
        ticks: world.now(),
    };
    (trace, probe)
}

/// What the fast-path run took.
#[derive(Debug, Default, Clone, Copy)]
pub struct Taken(pub [usize; 6]);

impl Taken {
    pub fn of(probe: &IncrementalPathProbe) -> Self {
        let mut out = [0; 6];
        for (i, p) in ALL_PATHS.iter().enumerate() {
            out[i] = probe.taken(*p);
        }
        Self(out)
    }

    pub fn get(&self, p: FastPath) -> usize {
        self.0[p as usize]
    }

    pub fn add(&mut self, other: Self) {
        for (a, b) in self.0.iter_mut().zip(other.0) {
            *a += b;
        }
    }

    pub fn any(&self) -> bool {
        self.0.iter().any(|n| *n > 0)
    }
}

pub const ALL_PATHS: [FastPath; 6] = [
    FastPath::CompiledItems,
    FastPath::InlineStreamBatch,
    FastPath::LeafItems,
    FastPath::InlineGroup,
    FastPath::SingleLeafGroup,
    FastPath::BorrowedParent,
];

/// Run `case` on both paths in `mode`: `Err` describes the first
/// difference, or a panic on either path (a panic is never agreement).
pub fn compare(
    schema: &Schema,
    case: &Case,
    mode: Mode,
    stop_after: Option<usize>,
) -> Result<Taken, String> {
    let guarded = |force: bool| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run(schema, case, force, mode, stop_after)
        }))
        .map_err(|p| {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default()
        })
    };
    let (fast, probe, general, general_probe) = match (guarded(false), guarded(true)) {
        (Ok((f, p)), Ok((g, gp))) => (f, p, g, gp),
        (Err(m), _) => return Err(format!("the fast path panicked: {m}")),
        (_, Err(m)) => return Err(format!("the general path panicked: {m}")),
    };
    assert_eq!(
        general_probe.any_taken(),
        0,
        "the forced run took a fast path"
    );
    if fast != general {
        return Err(describe(&fast, &general));
    }
    if fast.live_at_end != 0 {
        return Err(format!(
            "{} resolver futures / item streams outlived the response stream",
            fast.live_at_end
        ));
    }
    Ok(Taken::of(&probe))
}

fn describe(fast: &Trace, general: &Trace) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    match (&fast.payloads, &general.payloads) {
        (Ok(fast_payloads), Ok(general_payloads)) => {
            let count = fast_payloads.len().max(general_payloads.len());
            for index in 0..count {
                let left = fast_payloads.get(index).map_or("<none>", String::as_str);
                let right = general_payloads.get(index).map_or("<none>", String::as_str);
                if left != right {
                    let left = left.lines().next().unwrap_or("");
                    let right = right.lines().next().unwrap_or("");
                    let at = left
                        .bytes()
                        .zip(right.bytes())
                        .take_while(|(x, y)| x == y)
                        .count();
                    let from = left[..at]
                        .char_indices()
                        .rev()
                        .nth(150)
                        .map_or(0, |(i, _)| i);
                    let window = |s: &str| -> String { s[from..].chars().take(450).collect() };
                    let _ = writeln!(
                        out,
                        "payload {index} differs at byte {at}:\n  fast:    ...{}\n  general: ...{}",
                        window(left),
                        window(right)
                    );
                    break;
                }
            }
        }
        (f, g) => {
            let _ = writeln!(out, "fast: {f:?}\ngeneral: {g:?}");
        }
    }
    if fast.live_after != general.live_after {
        let _ = writeln!(
            out,
            "live after each payload: fast {:?}, general {:?}",
            fast.live_after, general.live_after
        );
    }
    if fast.calls != general.calls {
        let _ = writeln!(
            out,
            "resolver calls: fast {}, general {}",
            fast.calls, general.calls
        );
    }
    if fast.ticks != general.ticks {
        let _ = writeln!(out, "ticks: fast {}, general {}", fast.ticks, general.ticks);
    }
    out
}

/// Both modes, the whole stream and every truncation (cancellation by
/// dropping the stream after each payload): panics on a difference.
/// Returns what the fast path took over all runs.
pub fn check(schema: &Schema, case: &Case) -> Taken {
    let mut taken = Taken::default();
    for mode in [Mode::Eager, Mode::Lazy] {
        let t = compare(schema, case, mode, None).unwrap_or_else(|d| {
            panic!("{mode:?}: fast path differs from the general path for\n{}\nvariables {:?}\nroot {}\n{d}",
                case.query, case.variables, case.root.to_json_string())
        });
        taken.add(t);
        let (full, _) = run(schema, case, false, mode, None);
        let n = full.payloads.as_ref().map_or(0, Vec::len);
        for stop in 1..n {
            compare(schema, case, mode, Some(stop)).unwrap_or_else(|d| {
                panic!(
                    "{mode:?}, dropped after {stop} payloads: fast path differs for\n{}\n{d}",
                    case.query
                )
            });
        }
    }
    taken
}
