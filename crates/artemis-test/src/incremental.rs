//! Merging the payloads of an incremental response (`@defer` / `@stream`)
//! into the complete result.

use std::fmt;

use artemis_core::incremental::IncrementalResult;
use artemis_core::{OrderedMap, PathSegment, Value};
use artemis_server::Response;

use crate::path;
use crate::response::TestResponse;

/// The payloads of an incremental response and their merge.
#[derive(Debug, Clone)]
pub struct Incremental {
    payloads: Vec<TestResponse>,
    merged: TestResponse,
}

impl Incremental {
    pub(crate) fn new(payloads: Vec<TestResponse>, merged: TestResponse) -> Self {
        Self { payloads, merged }
    }

    /// The payloads as they were delivered.
    pub fn payloads(&self) -> &[TestResponse] {
        &self.payloads
    }

    /// The payloads as compact JSON, one per payload.
    pub fn payloads_to_json_strings(&self) -> Vec<String> {
        self.payloads
            .iter()
            .map(TestResponse::to_json_string)
            .collect()
    }

    /// The complete result the payloads add up to (see
    /// [`merge_incremental`]).
    pub fn merged(&self) -> &TestResponse {
        &self.merged
    }
}

/// Why payloads do not form a well-formed incremental response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeError {
    /// The payload (0-based) where merging failed.
    pub payload: usize,
    /// What was wrong.
    pub reason: String,
}

impl fmt::Display for MergeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "payload {}: {}", self.payload, self.reason)
    }
}

impl std::error::Error for MergeError {}

/// Merge the payloads of an incremental response into the complete result
/// a client reconstructs: deferred fragments' `data` merged into the
/// object at their pending path (plus `subPath`), streamed `items` appended
/// to the list at their pending path, and every error (initial, per result
/// and per completed entry) in delivery order. `extensions` of later
/// payloads are merged over earlier ones.
///
/// A single complete response (no incremental parts) merges to itself.
/// The result has the same values as
/// [`Server::execute`](artemis_server::Server::execute)'s response for the
/// same request (which ignores `@defer` and `@stream`), up to the order of
/// object keys and errors: a deferred fragment's fields are merged after
/// the keys already present, as a client merging the payloads does.
///
/// It also checks the payloads' protocol (spec/IncrementalMerge.tla): the
/// first payload carries `data` and announces work (`pending`), but no
/// `incremental` or `completed` entries; later ones carry no `data` and no
/// top-level `errors`; every id is announced once, at a path present in
/// the data; every result and completion refers to a pending id, and an id
/// completes once; a field is delivered once (deferred data never replaces
/// a value already in the data); nothing follows `hasNext: false`; the last
/// payload has `hasNext: false`; every pending id completes.
///
/// ```
/// use artemis_server::Response;
/// use artemis_test::merge_incremental;
///
/// let payloads = [
///     r#"{"data":{"a":1,"list":[1]},"pending":[{"id":"0","path":[]},{"id":"1","path":["list"]}],"hasNext":true}"#,
///     r#"{"incremental":[{"id":"0","data":{"b":2}},{"id":"1","items":[2,3]}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":false}"#,
/// ];
/// let payloads: Vec<Response> = payloads
///     .iter()
///     .map(|p| artemis_test::decode::response_from_json(p).unwrap())
///     .collect();
/// let merged = merge_incremental(&payloads).unwrap();
/// assert_eq!(merged.to_json_string(), r#"{"data":{"a":1,"list":[1,2,3],"b":2}}"#);
/// ```
pub fn merge_incremental(payloads: &[Response]) -> Result<Response, MergeError> {
    merge_incremental_refs(payloads.iter())
}

#[allow(clippy::too_many_lines)] // one pass over the payloads, checking as it goes
pub(crate) fn merge_incremental_refs<'a, I>(mut payloads: I) -> Result<Response, MergeError>
where
    I: ExactSizeIterator<Item = &'a Response>,
{
    let err = |payload: usize, reason: String| MergeError { payload, reason };
    let total = payloads.len();
    let Some(first) = payloads.next() else {
        return Err(err(0, "there are no payloads".to_owned()));
    };
    let mut merged = Response::new(first.data.clone(), first.errors.clone());
    merged.extensions.clone_from(&first.extensions);
    if first.incremental.is_none() {
        if total > 1 {
            return Err(err(
                1,
                "the first payload is a complete result, yet more payloads follow".to_owned(),
            ));
        }
        return Ok(merged);
    }
    if merged.data.is_none() {
        return Err(err(0, "the initial payload has no `data`".to_owned()));
    }
    let mut checker = Checker::with_capacity(
        first
            .incremental
            .as_deref()
            .map_or(0, |parts| parts.pending.len()),
    );
    for (i, payload) in std::iter::once(first).chain(payloads).enumerate() {
        let Some(parts) = payload.incremental.as_deref() else {
            return Err(err(i, "the payload has no incremental parts".to_owned()));
        };
        checker
            .payload(parts.has_next)
            .map_err(|r| err(i, r.to_owned()))?;
        if i == 0 {
            if !parts.incremental.is_empty() || !parts.completed.is_empty() {
                return Err(err(
                    0,
                    "the initial payload carries `incremental` or `completed` entries".to_owned(),
                ));
            }
        } else {
            if payload.data.is_some() {
                return Err(err(i, "a subsequent payload carries `data`".to_owned()));
            }
            if !payload.errors.is_empty() {
                return Err(err(
                    i,
                    "a subsequent payload carries top-level `errors`".to_owned(),
                ));
            }
            for (k, v) in &payload.extensions {
                merged.extensions.insert(k.clone(), v.clone());
            }
        }
        for p in &parts.pending {
            checker
                .on(&p.id, IdEvent::Announce, Some(&p.path))
                .map_err(|e| err(i, e.describe(&p.id, "")))?;
        }
        let data = merged.data.as_mut().expect("checked above");
        for result in &parts.incremental {
            match result {
                IncrementalResult::Defer {
                    id,
                    data: fields,
                    sub_path,
                    errors,
                } => {
                    let at = checker
                        .on(id, IdEvent::Result, None)
                        .map_err(|e| err(i, e.describe(id, "a deferred result")))?;
                    let target = navigate_two(data, at, sub_path).map_err(|r| err(i, r))?;
                    let Value::Object(target) = target else {
                        let full = join_paths(at, sub_path);
                        return Err(err(
                            i,
                            format!(
                                "deferred data for id {id:?} targets `{}`, which is {}",
                                path::render(&full),
                                path::describe(target)
                            ),
                        ));
                    };
                    let Value::Object(fields) = fields else {
                        return Err(err(
                            i,
                            format!("deferred data for id {id:?} is not an object"),
                        ));
                    };
                    merge_object(target, fields).map_err(|mut rev_keys| {
                        rev_keys.reverse();
                        let mut full = join_paths(at, sub_path);
                        full.extend(rev_keys.into_iter().map(|k| PathSegment::Field(k.to_owned())));
                        err(
                            i,
                            format!(
                                "deferred data for id {id:?} delivers `{}` again (already in the data)",
                                path::render(&full)
                            ),
                        )
                    })?;
                    merged.errors.extend(errors.iter().cloned());
                }
                IncrementalResult::Stream { id, items, errors } => {
                    let at = checker
                        .on(id, IdEvent::Result, None)
                        .map_err(|e| err(i, e.describe(id, "streamed items")))?;
                    let target = navigate(data, at).map_err(|r| err(i, r))?;
                    let Value::List(list) = target else {
                        return Err(err(
                            i,
                            format!(
                                "streamed items for id {id:?} target `{}`, which is {}",
                                path::render(at),
                                path::describe(target)
                            ),
                        ));
                    };
                    list.extend(items.iter().cloned());
                    merged.errors.extend(errors.iter().cloned());
                }
            }
        }
        for c in &parts.completed {
            checker
                .on(&c.id, IdEvent::Complete, None)
                .map_err(|e| err(i, e.describe(&c.id, "completed")))?;
            merged.errors.extend(c.errors.iter().cloned());
        }
        // An id announced by this payload sits in the data delivered by now
        // (its parent is delivered first, at the latest in this payload).
        for p in &parts.pending {
            if navigate_ref(data, &p.path).is_none() {
                return Err(err(
                    i,
                    format!(
                        "id {:?} is announced at `{}`, which is not in the data",
                        p.id,
                        path::render(&p.path)
                    ),
                ));
            }
        }
    }
    let last = total - 1;
    checker.end().map_err(|r| err(last, r))?;
    Ok(merged)
}

/// Where the response is (spec/IncrementalMerge.tla, the payload level).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Phase {
    /// No payload yet.
    #[default]
    Initial,
    /// The last payload had `hasNext: true`.
    Open,
    /// The last payload had `hasNext: false`.
    Closed,
}

/// A payload with its `hasNext`, or the end of the payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadEvent {
    Payload { has_next: bool },
    End,
}

/// The only place the payload phase changes.
pub(crate) fn payload_transition(phase: Phase, event: PayloadEvent) -> Result<Phase, &'static str> {
    match (phase, event) {
        (Phase::Initial | Phase::Open, PayloadEvent::Payload { has_next: true }) => Ok(Phase::Open),
        (Phase::Initial | Phase::Open, PayloadEvent::Payload { has_next: false }) => {
            Ok(Phase::Closed)
        }
        (Phase::Closed, PayloadEvent::Payload { .. }) => Err("a payload follows `hasNext: false`"),
        (Phase::Initial, PayloadEvent::End) => Err("there are no payloads"),
        (Phase::Open, PayloadEvent::End) => Err("the last payload has `hasNext: true`"),
        (Phase::Closed, PayloadEvent::End) => Ok(Phase::Closed),
    }
}

/// One id's lifecycle (spec/IncrementalMerge.tla, `cState`). `Unknown`
/// ids are the ones absent from the checker's table; ids are never
/// removed, so an id cannot be announced again (M-1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdState {
    Unknown,
    Pending,
    Completed,
}

/// What a payload does to an id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdEvent {
    /// A `pending` entry.
    Announce,
    /// An `incremental` entry (deferred data or stream items).
    Result,
    /// A `completed` entry.
    Complete,
}

/// Why an id event is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdError {
    AnnouncedTwice,
    AnnouncedBefore,
    Unknown,
    AlreadyCompleted,
    CompletedTwice,
}

impl IdError {
    fn describe(self, id: &str, what: &str) -> String {
        match self {
            Self::AnnouncedTwice => format!("id {id:?} is announced twice"),
            Self::AnnouncedBefore => format!("id {id:?} was announced before"),
            Self::Unknown if what == "completed" => {
                format!("completed refers to unknown id {id:?}")
            }
            Self::Unknown if what == "streamed items" => {
                format!("streamed items refer to unknown id {id:?}")
            }
            Self::Unknown => format!("{what} refers to unknown id {id:?}"),
            Self::AlreadyCompleted if what == "streamed items" => {
                format!("streamed items refer to id {id:?}, which already completed")
            }
            Self::AlreadyCompleted => {
                format!("{what} refers to id {id:?}, which already completed")
            }
            Self::CompletedTwice => format!("id {id:?} is completed twice"),
        }
    }
}

/// The only place an id's state changes.
#[allow(clippy::match_same_arms)] // one row per rule
pub(crate) fn id_transition(state: IdState, event: IdEvent) -> Result<IdState, IdError> {
    match (state, event) {
        (IdState::Unknown, IdEvent::Announce) => Ok(IdState::Pending),
        (IdState::Unknown, IdEvent::Result | IdEvent::Complete) => Err(IdError::Unknown),
        (IdState::Pending, IdEvent::Announce) => Err(IdError::AnnouncedTwice),
        (IdState::Pending, IdEvent::Result) => Ok(IdState::Pending),
        (IdState::Pending, IdEvent::Complete) => Ok(IdState::Completed),
        (IdState::Completed, IdEvent::Announce) => Err(IdError::AnnouncedBefore),
        (IdState::Completed, IdEvent::Result) => Err(IdError::AlreadyCompleted),
        (IdState::Completed, IdEvent::Complete) => Err(IdError::CompletedTwice),
    }
}

/// Maximum canonical decimal id (`"0"`..`"4095"`) stored in the dense O(1)
/// lookup table inside [`Checker`]; any other id falls back to `by_str`.
const MAX_DENSE_ID: usize = 4096;

/// Parse a canonical non-negative decimal integer id (`"0"` or `[1-9][0-9]*`)
/// strictly below [`MAX_DENSE_ID`]. Leading zeros like `"01"` return `None` so
/// they never collide with `"1"`.
#[inline]
fn parse_dense_id(id: &str) -> Option<usize> {
    let bytes = id.as_bytes();
    let &first = bytes.first()?;
    if first == b'0' {
        return (bytes.len() == 1).then_some(0);
    }
    if !matches!(first, b'1'..=b'9') || bytes.len() > 4 {
        return None;
    }
    let mut n = usize::from(first - b'0');
    for &b in &bytes[1..] {
        if !b.is_ascii_digit() {
            return None;
        }
        n = n * 10 + usize::from(b - b'0');
    }
    (n < MAX_DENSE_ID).then_some(n)
}

/// The protocol state of one incremental response: its phase and every
/// id it announced, borrowing both ids and paths from the payload slice.
#[derive(Debug, Default)]
pub(crate) struct Checker<'a> {
    phase: Phase,
    /// Announced ids in exact announcement order (for `end()` diagnostics).
    entries: Vec<(&'a str, IdState, &'a [PathSegment])>,
    /// O(1) index from canonical decimal id `n` -> `entry_idx + 1` (`0` = absent).
    by_num: Vec<u32>,
    /// Fallback map for non-canonical or large ids.
    by_str: OrderedMap<&'a str, usize>,
    /// Count of entries currently in `IdState::Pending` for O(1) `end()`.
    pending_count: usize,
}

impl<'a> Checker<'a> {
    fn with_capacity(pending_hint: usize) -> Self {
        Self {
            phase: Phase::Initial,
            entries: Vec::with_capacity(pending_hint),
            by_num: Vec::new(),
            by_str: OrderedMap::new(),
            pending_count: 0,
        }
    }

    #[inline]
    fn payload(&mut self, has_next: bool) -> Result<(), &'static str> {
        self.phase = payload_transition(self.phase, PayloadEvent::Payload { has_next })?;
        Ok(())
    }

    /// Apply `event` to `id` (with the announced `path`); returns the id's path.
    #[inline]
    fn on(
        &mut self,
        id: &'a str,
        event: IdEvent,
        path: Option<&'a [PathSegment]>,
    ) -> Result<&'a [PathSegment], IdError> {
        let existing_idx = if let Some(n) = parse_dense_id(id) {
            self.by_num
                .get(n)
                .copied()
                .and_then(|slot| (slot != 0).then(|| (slot - 1) as usize))
        } else {
            self.by_str.get(id).copied()
        };

        if let Some(idx) = existing_idx {
            let entry = &mut self.entries[idx];
            let prev = entry.1;
            let next = id_transition(prev, event)?;
            entry.1 = next;
            if prev == IdState::Pending && next == IdState::Completed {
                self.pending_count -= 1;
            }
            Ok(entry.2)
        } else {
            let next = id_transition(IdState::Unknown, event)?;
            let path = path.unwrap_or(&[]);
            let idx = self.entries.len();
            self.entries.push((id, next, path));
            if next == IdState::Pending {
                self.pending_count += 1;
            }
            if let Some(n) = parse_dense_id(id) {
                if n >= self.by_num.len() {
                    let target_len = (n + 1).max(self.entries.capacity().min(MAX_DENSE_ID));
                    self.by_num.resize(target_len, 0);
                }
                #[allow(clippy::cast_possible_truncation)]
                {
                    self.by_num[n] = (idx + 1) as u32;
                }
            } else {
                self.by_str.insert(id, idx);
            }
            Ok(path)
        }
    }

    fn end(&mut self) -> Result<(), String> {
        self.phase = payload_transition(self.phase, PayloadEvent::End).map_err(str::to_owned)?;
        if self.pending_count == 0 {
            return Ok(());
        }
        let open: Vec<&str> = self
            .entries
            .iter()
            .filter(|(_, s, _)| *s == IdState::Pending)
            .map(|(id, _, _)| *id)
            .collect();
        Err(format!("ids never completed: {}", open.join(", ")))
    }
}

fn join_paths(a: &[PathSegment], b: &[PathSegment]) -> Vec<PathSegment> {
    let mut full = Vec::with_capacity(a.len() + b.len());
    full.extend(a.iter().cloned());
    full.extend(b.iter().cloned());
    full
}

/// Merge `fields` into `target`: new keys are appended and objects present on
/// both sides are merged recursively; any other value already present is a
/// field delivered twice (the conflicting key path is returned in reverse
/// order so the happy path allocates nothing).
fn merge_object<'a>(
    target: &mut OrderedMap<String, Value>,
    fields: &'a OrderedMap<String, Value>,
) -> Result<(), Vec<&'a str>> {
    if target.is_empty() {
        target.clone_from(fields);
        return Ok(());
    }
    for (k, v) in fields {
        if let Value::Object(more) = v {
            match target.get_mut(k.as_str()) {
                Some(Value::Object(existing)) => {
                    if let Err(mut rev_path) = merge_object(existing, more) {
                        rev_path.push(k.as_str());
                        return Err(rev_path);
                    }
                }
                Some(_) => return Err(vec![k.as_str()]),
                None => {
                    target.insert(k.clone(), v.clone());
                }
            }
        } else if target.insert(k.clone(), v.clone()).is_some() {
            return Err(vec![k.as_str()]);
        }
    }
    Ok(())
}

fn navigate_ref<'v>(root: &'v Value, at: &[PathSegment]) -> Option<&'v Value> {
    let mut current = root;
    for seg in at {
        current = match (seg, current) {
            (PathSegment::Field(f), Value::Object(map)) => map.get(f.as_str())?,
            (PathSegment::Index(n), Value::List(items)) => items.get(*n)?,
            _ => return None,
        };
    }
    Some(current)
}

fn step_mut<'v>(current: &'v mut Value, seg: &PathSegment) -> Option<&'v mut Value> {
    match (seg, current) {
        (PathSegment::Field(f), Value::Object(map)) => map.get_mut(f.as_str()),
        (PathSegment::Index(n), Value::List(items)) => items.get_mut(*n),
        _ => None,
    }
}

fn navigate<'v>(root: &'v mut Value, at: &[PathSegment]) -> Result<&'v mut Value, String> {
    let mut current = root;
    for (i, seg) in at.iter().enumerate() {
        current = step_mut(current, seg).ok_or_else(|| {
            format!(
                "path `{}` does not exist in the data (stopped after `{}`)",
                path::render(at),
                path::render(&at[..i])
            )
        })?;
    }
    Ok(current)
}

fn navigate_two<'v>(
    root: &'v mut Value,
    a: &[PathSegment],
    b: &[PathSegment],
) -> Result<&'v mut Value, String> {
    if b.is_empty() {
        return navigate(root, a);
    }
    let mut current = root;
    for (i, seg) in a.iter().chain(b.iter()).enumerate() {
        current = step_mut(current, seg).ok_or_else(|| {
            let full = join_paths(a, b);
            format!(
                "path `{}` does not exist in the data (stopped after `{}`)",
                path::render(&full),
                path::render(&full[..i])
            )
        })?;
    }
    Ok(current)
}

#[cfg(test)]
mod tests {
    use crate::decode::response_from_json;

    use super::merge_incremental;

    #[test]
    fn checker_handles_leading_zero_non_numeric_and_large_ids_in_order() {
        let payloads: Vec<_> = [
            r#"{"data":{"a":1},"pending":[{"id":"01","path":[]},{"id":"1","path":[]},{"id":"abc","path":[]},{"id":"5000","path":[]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"1","data":{"b":2}}],"completed":[{"id":"1"}],"hasNext":false}"#,
        ]
        .iter()
        .map(|s| response_from_json(s).unwrap())
        .collect();
        let err = merge_incremental(&payloads).unwrap_err();
        assert_eq!(
            err.to_string(),
            "payload 1: ids never completed: 01, abc, 5000"
        );
    }
}
