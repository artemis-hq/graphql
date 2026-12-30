//! Built-in [`FieldTimingInstrumentation`] and [`FieldTiming`].

use std::any::Any;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use super::{
    ExecutionId, ExecutionInfo, FieldInstrumentationContext, Instrumentation, InstrumentationPhases,
};
use crate::error::{GraphQLError, PathSegment};
use crate::executor::ExecutionResponse;
use crate::map::OrderedMap;
use crate::value::Value;

// ---------------------------------------------------------------------------
// Built-in: FieldTimingInstrumentation
// ---------------------------------------------------------------------------

/// Recorded timing sample for a single resolved GraphQL field.
#[derive(Debug, Clone)]
pub struct FieldTiming {
    /// Concrete parent type name.
    pub parent_type: String,
    /// Schema field name.
    pub field_name: String,
    /// Response path to this field.
    pub path: Vec<PathSegment>,
    /// Elapsed wall-clock duration for resolving this field.
    pub duration: Duration,
}

/// Lifecycle of one execution's recording session inside a
/// [`FieldTimingInstrumentation`].
///
/// Model-checked in `spec/FieldTiming.tla`; [`timing_transition`] is pinned to
/// that spec's transition table by a unit test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimingPhase {
    /// No session exists for this execution (not started, or already finished).
    Absent,
    /// `on_execute_start` ran: samples of this execution are being recorded.
    Recording,
}

/// Hook of one execution observed by a [`FieldTimingInstrumentation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimingEvent {
    ExecuteStart,
    FieldEnd,
    ExecuteEnd,
    ExecuteCancelled,
}

/// Side effect to apply on the session after a [`timing_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimingAction {
    /// Create an empty session for this execution.
    Open,
    /// Append the field sample to this execution's session.
    Record,
    /// Remove the session, attach its samples to the response, and keep them
    /// as the [`FieldTimingInstrumentation::timings`] snapshot.
    Publish,
    /// Remove the session and drop its samples.
    Discard,
    /// Nothing to do (the event does not belong to a live session).
    Ignore,
}

/// Pure transition function of one execution's timing session.
///
/// Every `(phase, event)` pair is decided here; nothing else writes a session.
pub(crate) const fn timing_transition(
    phase: TimingPhase,
    event: TimingEvent,
) -> (TimingPhase, TimingAction) {
    use TimingAction as A;
    use TimingEvent as E;
    use TimingPhase as P;
    match (phase, event) {
        // A start always begins from an empty sample set (a repeated start for
        // the same id restarts the session rather than mixing two runs).
        (P::Absent | P::Recording, E::ExecuteStart) => (P::Recording, A::Open),
        (P::Recording, E::FieldEnd) => (P::Recording, A::Record),
        // `on_execute_end` publishes the session's samples (an empty set when
        // this instance never saw the execution start).
        (P::Recording | P::Absent, E::ExecuteEnd) => (P::Absent, A::Publish),
        (P::Recording, E::ExecuteCancelled) => (P::Absent, A::Discard),
        // Hooks of an execution this instance never saw start (or that already
        // finished) must not touch any other execution's samples.
        (P::Absent, E::FieldEnd | E::ExecuteCancelled) => (P::Absent, A::Ignore),
    }
}

/// Fibonacci hasher for [`ExecutionId`] keys (sequential `u64`s): one multiply
/// instead of `SipHash` on the per-field `on_field_end` path.
#[derive(Debug, Default, Clone, Copy)]
struct BuildExecutionIdHasher;

#[derive(Default)]
struct ExecutionIdHasher(u64);

impl std::hash::BuildHasher for BuildExecutionIdHasher {
    type Hasher = ExecutionIdHasher;
    fn build_hasher(&self) -> ExecutionIdHasher {
        ExecutionIdHasher(0)
    }
}

impl std::hash::Hasher for ExecutionIdHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(b)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

/// Compact interned path segment inside a [`CompactSession`].
#[derive(Debug, Clone, Copy)]
enum CompactPathSeg {
    Field(u32),
    Index(usize),
}

/// Compact fixed-size timing sample stored inside a [`CompactSession`].
#[derive(Debug, Clone, Copy)]
struct CompactSample {
    parent_type: u32,
    field_name: u32,
    path_start: u32,
    path_len: u32,
    duration: Duration,
}

/// Borrowed field-end payload passed into [`TimingSessions::apply`] so
/// `on_field_end` performs zero heap allocations per resolved field.
#[derive(Clone, Copy)]
struct RawFieldSample<'a> {
    parent_type: &'a str,
    field_name: &'a str,
    path: &'a [PathSegment],
    duration: Duration,
}

/// String-interned, flat-buffer timing storage for a single execution.
///
/// Avoids cloning `parent_type`, `field_name`, and `Vec<PathSegment>` on every
/// field resolution; public [`FieldTiming`] entries are materialized lazily
/// only when [`FieldTimingInstrumentation::timings`] is called.
#[derive(Debug, Default, Clone)]
struct CompactSession {
    strings: OrderedMap<String, u32>,
    path_segs: Vec<CompactPathSeg>,
    samples: Vec<CompactSample>,
}

impl CompactSession {
    #[inline]
    fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.strings.get_str(s) {
            return id;
        }
        let id = u32::try_from(self.strings.len()).expect("timing string interner overflow");
        self.strings.push_unique(s.to_owned(), id);
        id
    }

    fn record(&mut self, raw: RawFieldSample<'_>) {
        let parent_type = self.intern(raw.parent_type);
        let field_name = self.intern(raw.field_name);
        let path_start = u32::try_from(self.path_segs.len()).expect("timing path buffer overflow");
        self.path_segs.reserve(raw.path.len());
        for seg in raw.path {
            let compact = match seg {
                PathSegment::Field(name) => {
                    let id = if name.as_str() == raw.field_name {
                        field_name
                    } else {
                        self.intern(name)
                    };
                    CompactPathSeg::Field(id)
                }
                PathSegment::Index(idx) => CompactPathSeg::Index(*idx),
            };
            self.path_segs.push(compact);
        }
        let path_len = u32::try_from(raw.path.len()).expect("timing path length overflow");
        self.samples.push(CompactSample {
            parent_type,
            field_name,
            path_start,
            path_len,
            duration: raw.duration,
        });
    }

    fn to_field_timings(&self) -> Vec<FieldTiming> {
        let table = self.strings.as_slice();
        let mut out = Vec::with_capacity(self.samples.len());
        for sample in &self.samples {
            let start = sample.path_start as usize;
            let end = start + sample.path_len as usize;
            let mut path = Vec::with_capacity(sample.path_len as usize);
            for &seg in &self.path_segs[start..end] {
                match seg {
                    CompactPathSeg::Field(id) => {
                        path.push(PathSegment::Field(table[id as usize].0.clone()));
                    }
                    CompactPathSeg::Index(idx) => path.push(PathSegment::Index(idx)),
                }
            }
            out.push(FieldTiming {
                parent_type: table[sample.parent_type as usize].0.clone(),
                field_name: table[sample.field_name as usize].0.clone(),
                path,
                duration: sample.duration,
            });
        }
        out
    }

    fn to_tracing_value(&self) -> Value {
        let table = self.strings.as_slice();
        let mut resolvers = Vec::with_capacity(self.samples.len());
        for sample in &self.samples {
            let mut m = OrderedMap::with_capacity(4);
            m.push_unique(
                "parentType".to_owned(),
                Value::String(table[sample.parent_type as usize].0.clone()),
            );
            m.push_unique(
                "fieldName".to_owned(),
                Value::String(table[sample.field_name as usize].0.clone()),
            );
            let start = sample.path_start as usize;
            let end = start + sample.path_len as usize;
            let mut path_vals = Vec::with_capacity(sample.path_len as usize);
            for &seg in &self.path_segs[start..end] {
                match seg {
                    CompactPathSeg::Field(id) => {
                        path_vals.push(Value::String(table[id as usize].0.clone()));
                    }
                    CompactPathSeg::Index(i) => {
                        path_vals.push(Value::Int(i64::try_from(i).unwrap_or(i64::MAX)));
                    }
                }
            }
            m.push_unique("path".to_owned(), Value::List(path_vals));
            m.push_unique(
                "durationNs".to_owned(),
                Value::Int(i64::try_from(sample.duration.as_nanos()).unwrap_or(i64::MAX)),
            );
            resolvers.push(Value::Object(m));
        }
        let mut tracing = OrderedMap::with_capacity(1);
        tracing.push_unique("resolvers".to_owned(), Value::List(resolvers));
        Value::Object(tracing)
    }
}

/// Zero-HashMap inline map for the common 0–1 concurrent execution case,
/// promoting to a Fibonacci-hashed `HashMap` when multiple executions overlap.
#[derive(Debug, Default)]
enum RecordingSessions {
    #[default]
    Empty,
    One(ExecutionId, CompactSession),
    Many(HashMap<ExecutionId, CompactSession, BuildExecutionIdHasher>),
}

impl RecordingSessions {
    #[inline]
    fn contains(&self, id: ExecutionId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(cur, _) => *cur == id,
            Self::Many(map) => map.contains_key(&id),
        }
    }

    #[inline]
    fn open(&mut self, id: ExecutionId) {
        match std::mem::take(self) {
            Self::Empty => {
                *self = Self::One(id, CompactSession::default());
            }
            Self::One(cur, session) => {
                if cur == id {
                    *self = Self::One(id, CompactSession::default());
                } else {
                    let mut map = HashMap::with_capacity_and_hasher(4, BuildExecutionIdHasher);
                    map.insert(cur, session);
                    map.insert(id, CompactSession::default());
                    *self = Self::Many(map);
                }
            }
            Self::Many(mut map) => {
                map.insert(id, CompactSession::default());
                *self = Self::Many(map);
            }
        }
    }

    #[inline]
    fn get_mut(&mut self, id: ExecutionId) -> Option<&mut CompactSession> {
        match self {
            Self::Empty => None,
            Self::One(cur, session) => (*cur == id).then_some(session),
            Self::Many(map) => map.get_mut(&id),
        }
    }

    #[inline]
    fn remove(&mut self, id: ExecutionId) -> Option<CompactSession> {
        match self {
            Self::Empty => None,
            Self::One(cur, _) => {
                if *cur == id {
                    match std::mem::take(self) {
                        Self::One(_, session) => Some(session),
                        _ => unreachable!(),
                    }
                } else {
                    None
                }
            }
            Self::Many(map) => map.remove(&id),
        }
    }
}

/// All sessions of one [`FieldTimingInstrumentation`]: one per in-flight
/// execution, plus the samples of the most recently finished execution.
#[derive(Debug, Default)]
struct TimingSessions {
    recording: RecordingSessions,
    last_finished: std::sync::Arc<CompactSession>,
}

impl TimingSessions {
    /// Apply `event` for execution `id` (the only writer of any session).
    fn apply(&mut self, id: ExecutionId, event: TimingEvent, sample: Option<RawFieldSample<'_>>) {
        let phase = if self.recording.contains(id) {
            TimingPhase::Recording
        } else {
            TimingPhase::Absent
        };
        match timing_transition(phase, event).1 {
            TimingAction::Open => {
                self.recording.open(id);
            }
            TimingAction::Record => {
                if let (Some(session), Some(sample)) = (self.recording.get_mut(id), sample) {
                    session.record(sample);
                }
            }
            TimingAction::Publish => {
                self.last_finished =
                    std::sync::Arc::new(self.recording.remove(id).unwrap_or_default());
            }
            TimingAction::Discard => {
                self.recording.remove(id);
            }
            TimingAction::Ignore => {}
        }
    }
}

/// Records per-field resolution durations and optionally attaches a `tracing`
/// summary to `response.extensions`.
///
/// One instance may be shared by any number of concurrent executions: samples
/// are recorded per [`ExecutionId`], so each response's `tracing` holds exactly
/// the fields of that execution.
#[derive(Debug, Default)]
pub struct FieldTimingInstrumentation {
    attach_extensions: bool,
    sessions: Mutex<TimingSessions>,
}

impl FieldTimingInstrumentation {
    /// Create a new `FieldTimingInstrumentation`.
    pub fn new(attach_extensions: bool) -> Self {
        Self {
            attach_extensions,
            sessions: Mutex::new(TimingSessions::default()),
        }
    }

    /// Return a snapshot of the [`FieldTiming`] entries of the most recently
    /// finished execution.
    pub fn timings(&self) -> Vec<FieldTiming> {
        let finished = std::sync::Arc::clone(&self.lock().last_finished);
        finished.to_field_timings()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TimingSessions> {
        // Poison-tolerant: `on_execute_cancelled` may run while a panicking
        // resolver unwinds, and every session write is a single complete step.
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Instrumentation for FieldTimingInstrumentation {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::EXECUTE.union(InstrumentationPhases::FIELD)
    }

    fn on_field_start(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn Any + Send>> {
        Some(Box::new(Instant::now()))
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        state: Option<Box<dyn Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
        let Some(started) = state.and_then(|s| s.downcast::<Instant>().ok()) else {
            return;
        };
        let duration = started.elapsed();
        let sample = RawFieldSample {
            parent_type: &ctx.parent_type.name,
            field_name: &ctx.field_def.name,
            path: ctx.path,
            duration,
        };
        self.lock()
            .apply(ctx.execution_id, TimingEvent::FieldEnd, Some(sample));
    }

    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        self.lock()
            .apply(info.execution_id, TimingEvent::ExecuteStart, None);
    }

    fn on_execute_cancelled(&self, info: &ExecutionInfo<'_>) {
        self.lock()
            .apply(info.execution_id, TimingEvent::ExecuteCancelled, None);
    }

    fn on_execute_end(&self, info: &ExecutionInfo<'_>, response: &mut ExecutionResponse) {
        let finished = {
            let mut sessions = self.lock();
            sessions.apply(info.execution_id, TimingEvent::ExecuteEnd, None);
            if !self.attach_extensions {
                return;
            }
            std::sync::Arc::clone(&sessions.last_finished)
        };
        let tracing_val = finished.to_tracing_value();
        response
            .extensions
            .insert("tracing".to_owned(), tracing_val);
    }
}
