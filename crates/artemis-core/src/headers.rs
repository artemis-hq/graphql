//! Transport-agnostic HTTP response header propagation.
//!
//! [`ResponseHeaders`] attaches outgoing HTTP response headers (such as
//! `Cache-Control`, `Vary`, or custom `x-*` headers) to an
//! [`ExecutionResponse`](crate::ExecutionResponse) without coupling
//! `artemis-core` or `artemis-server` to any HTTP crate.
//!
//! - **Zero allocation when unused.** [`ResponseHeaders`] stores its entries
//!   behind `Option<Box<Vec<ResponseHeader>>>` (one pointer on
//!   [`ExecutionResponse`](crate::ExecutionResponse)), and
//!   [`ResponseHeaderSink`] lazily initializes its backing storage only on the
//!   first header write or [`ResponseHeaderSink::handle`] call.
//! - **Resolvers and instrumentations.** Resolvers record headers through
//!   [`ResolveContext::set_response_header`](crate::ResolveContext::set_response_header)
//!   / [`ResolveContext::append_response_header`](crate::ResolveContext::append_response_header)
//!   (or move a [`ResponseHeadersHandle`] into an `async move` future).
//!   Instrumentations can inspect, supplement, or override them on
//!   `&mut ExecutionResponse` in
//!   [`Instrumentation::on_execute_end`](crate::Instrumentation::on_execute_end)
//!   or [`Instrumentation::on_request_end`](crate::Instrumentation::on_request_end).
//! - **Transport invariants.** HTTP transports (such as `artemis-axum`) apply
//!   these headers while protecting transport-owned headers (`Content-Type`,
//!   `Allow`, `Content-Length`, `Transfer-Encoding`, and persisted-operation
//!   error `Cache-Control`).
//! - **Single responses only.** Headers reach HTTP only on a response sent as
//!   one body. Headers emitted while resolving a subscription's source
//!   stream, a deferred fragment or streamed list items, or any execution
//!   answered as an event stream or multipart body are dropped: by then the
//!   HTTP head has been sent (or is sent before the first payload).

use std::borrow::Cow;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

/// Maximum HTTP header name length accepted by `http::HeaderName` (`(1 << 15) - 1`).
const MAX_HEADER_NAME_LEN: usize = 32_767;

/// Return `true` if `name` is a valid HTTP header field name (non-empty
/// RFC 9110 `token = 1*tchar` within `http::HeaderName`'s length limit).
#[inline]
pub(crate) fn is_valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_HEADER_NAME_LEN
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

/// Return `true` if `value` is a valid HTTP header field value for
/// `http::HeaderValue::from_str` (visible ASCII `0x21..=0x7E`, SP `0x20`, or
/// HTAB `0x09`; no CR/LF/NUL/CTL/DEL or non-ASCII bytes).
#[inline]
pub(crate) fn is_valid_header_value(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b == b'\t' || (0x20..=0x7E).contains(&b))
}

#[inline]
fn validate_header(name: &str, value: &str) -> HeaderValidity {
    if is_valid_header_name(name) && is_valid_header_value(value) {
        HeaderValidity::Valid
    } else {
        HeaderValidity::Invalid
    }
}

/// Whether a header `(name, value)` pair passes HTTP field validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderValidity {
    Valid,
    Invalid,
}

/// Pure decision for mutating a [`ResponseHeaders`] collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderWriteAction {
    /// Retain unrelated entries and push a [`HeaderOp::Set`] entry.
    ReplaceAndPush,
    /// Push a [`HeaderOp::Append`] entry without removing existing entries.
    PushAppend,
    /// Reject invalid header name or value without mutating or allocating.
    Reject,
}

/// Pure 4-row decision table for [`ResponseHeaders::insert`] /
/// [`ResponseHeaders::append`].
///
/// Pinned to `EntryDecision(op, valid)` in `spec/ResponseHeaders.tla`.
#[inline]
pub(crate) const fn header_entry_decision(
    op: HeaderOp,
    validity: HeaderValidity,
) -> HeaderWriteAction {
    match (op, validity) {
        (HeaderOp::Set, HeaderValidity::Valid) => HeaderWriteAction::ReplaceAndPush,
        (HeaderOp::Append, HeaderValidity::Valid) => HeaderWriteAction::PushAppend,
        (HeaderOp::Set | HeaderOp::Append, HeaderValidity::Invalid) => HeaderWriteAction::Reject,
    }
}

/// How a [`ResponseHeader`] should be applied to an outgoing transport response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeaderOp {
    /// Replace any existing values for this header name (equivalent to
    /// `HeaderMap::insert`).
    Set,
    /// Append a value without removing existing values for this header name
    /// (equivalent to `HeaderMap::append`).
    Append,
}

/// A single transport-agnostic HTTP response header entry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResponseHeader {
    /// Header name (ASCII, compared case-insensitively).
    pub name: Cow<'static, str>,
    /// Header value.
    pub value: Cow<'static, str>,
    /// Whether the transport should replace or append this header.
    pub op: HeaderOp,
}

impl ResponseHeader {
    /// Construct a header entry that replaces any existing values for `name`.
    #[inline]
    pub fn set(name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            op: HeaderOp::Set,
        }
    }

    /// Construct a header entry that appends `value` for `name`.
    #[inline]
    pub fn append(name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            op: HeaderOp::Append,
        }
    }
}

/// Transport-agnostic collection of outgoing HTTP response headers attached to
/// an [`ExecutionResponse`](crate::ExecutionResponse).
///
/// Stored out-of-line behind `Option<Box<Vec<ResponseHeader>>>` so responses
/// without custom headers incur zero heap allocations and only a single pointer
/// of inline space.
#[derive(Debug, Clone, Default)]
pub struct ResponseHeaders {
    // Boxed intentionally so the empty case is a single pointer (8 bytes) on
    // `ExecutionResponse` rather than 24 bytes for an inline `Vec`.
    #[allow(clippy::box_collection)]
    entries: Option<Box<Vec<ResponseHeader>>>,
}

const _: () = assert!(std::mem::size_of::<ResponseHeaders>() == std::mem::size_of::<usize>());

impl PartialEq for ResponseHeaders {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for ResponseHeaders {}

impl ResponseHeaders {
    /// Create an empty header list (zero heap allocations).
    #[inline]
    pub const fn new() -> Self {
        Self { entries: None }
    }

    /// Return `true` if no response headers are present.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.as_deref().is_none_or(Vec::is_empty)
    }

    /// Number of header entries stored.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.as_deref().map_or(0, Vec::len)
    }

    /// Borrow all header entries in insertion order.
    #[inline]
    pub fn as_slice(&self) -> &[ResponseHeader] {
        self.entries.as_deref().map_or(&[], Vec::as_slice)
    }

    /// Iterate over all header entries in insertion order.
    #[inline]
    pub fn iter(&self) -> std::slice::Iter<'_, ResponseHeader> {
        self.as_slice().iter()
    }

    /// Set a header, replacing any prior entries in this collection with the
    /// same ASCII case-insensitive name and marking it [`HeaderOp::Set`].
    ///
    /// Invalid HTTP header names or values (non-`tchar` names, CR/LF/NUL/CTL,
    /// DEL, or non-ASCII values) are ignored without allocating or erasing
    /// prior valid entries for `name`.
    pub fn insert(
        &mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        let name = name.into();
        let value = value.into();
        match header_entry_decision(HeaderOp::Set, validate_header(&name, &value)) {
            HeaderWriteAction::ReplaceAndPush => {
                let vec = self
                    .entries
                    .get_or_insert_with(|| Box::new(Vec::with_capacity(2)));
                vec.retain(|h| !h.name.eq_ignore_ascii_case(&name));
                vec.push(ResponseHeader {
                    name,
                    value,
                    op: HeaderOp::Set,
                });
            }
            HeaderWriteAction::PushAppend => unreachable!("Set never produces PushAppend"),
            HeaderWriteAction::Reject => {}
        }
    }

    /// Append a header value without removing prior entries for the same name,
    /// marking it [`HeaderOp::Append`].
    ///
    /// Invalid HTTP header names or values are ignored without allocating.
    pub fn append(
        &mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        let name = name.into();
        let value = value.into();
        match header_entry_decision(HeaderOp::Append, validate_header(&name, &value)) {
            HeaderWriteAction::PushAppend => {
                let vec = self
                    .entries
                    .get_or_insert_with(|| Box::new(Vec::with_capacity(2)));
                vec.push(ResponseHeader {
                    name,
                    value,
                    op: HeaderOp::Append,
                });
            }
            HeaderWriteAction::ReplaceAndPush => {
                unreachable!("Append never produces ReplaceAndPush")
            }
            HeaderWriteAction::Reject => {}
        }
    }

    /// Return the first value recorded for `name` (ASCII case-insensitive).
    pub fn get(&self, name: &str) -> Option<&str> {
        self.as_slice()
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value.as_ref())
    }

    /// Iterate over all values recorded for `name` (ASCII case-insensitive).
    pub fn get_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.as_slice()
            .iter()
            .filter(move |h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value.as_ref())
    }

    /// Return `true` if any entry matches `name` (ASCII case-insensitive).
    #[inline]
    pub fn contains(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Remove all entries matching `name` (ASCII case-insensitive).
    ///
    /// Returns `true` if at least one entry was removed.
    pub fn remove(&mut self, name: &str) -> bool {
        let Some(vec) = self.entries.as_deref_mut() else {
            return false;
        };
        let before = vec.len();
        vec.retain(|h| !h.name.eq_ignore_ascii_case(name));
        let removed = vec.len() != before;
        if vec.is_empty() {
            self.entries = None;
        }
        removed
    }

    /// Remove all headers and release any backing allocation.
    #[inline]
    pub fn clear(&mut self) {
        self.entries = None;
    }

    /// Merge `other` into `self`, honoring [`HeaderOp::Set`] vs
    /// [`HeaderOp::Append`] for each entry.
    pub fn extend_from(&mut self, other: Self) {
        let Some(other_vec) = other.entries else {
            return;
        };
        if other_vec.is_empty() {
            return;
        }
        if self.is_empty() {
            self.entries = Some(other_vec);
            return;
        }
        for header in *other_vec {
            match header.op {
                HeaderOp::Set => self.insert(header.name, header.value),
                HeaderOp::Append => self.append(header.name, header.value),
            }
        }
    }
}

impl IntoIterator for ResponseHeaders {
    type Item = ResponseHeader;
    type IntoIter = std::vec::IntoIter<ResponseHeader>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries
            .map_or_else(|| Vec::new().into_iter(), |v| (*v).into_iter())
    }
}

impl<'a> IntoIterator for &'a ResponseHeaders {
    type Item = &'a ResponseHeader;
    type IntoIter = std::slice::Iter<'a, ResponseHeader>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Lifecycle phase of a [`ResponseHeaderSink`] and its
/// [`ResponseHeadersHandle`] clones.
///
/// Model-checked in `spec/ResponseHeaders.tla`; [`sink_transition`] is pinned
/// to that spec's transition table on every `(SinkPhase, SinkEvent)` pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SinkPhase {
    /// No backing storage allocated and no handle issued (`OnceLock` empty).
    Unallocated,
    /// Shared backing storage is open and accepting valid writes.
    Open,
    /// Sink was drained (`into_headers`) or dropped; terminal absorbing phase.
    Closed,
}

/// Event observed by a [`ResponseHeaderSink`] / [`ResponseHeadersHandle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SinkEvent {
    SinkWriteValid,
    SinkWriteInvalid,
    AcquireHandle,
    HandleWriteValid,
    HandleWriteInvalid,
    Drain,
    DropSink,
}

/// Side effect to perform after [`sink_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SinkAction {
    /// Lazily allocate `Open(ResponseHeaders)` and write the valid header.
    InitAndWrite,
    /// Lazily allocate `Open(ResponseHeaders)` and clone a handle.
    InitHandle,
    /// Write the valid header into the existing `Open(ResponseHeaders)`.
    Write,
    /// Clone a handle to the existing `Open(ResponseHeaders)`.
    CloneHandle,
    /// Return an empty `ResponseHeaders` without allocating or locking.
    DrainEmpty,
    /// Move `ResponseHeaders` out and transition shared storage to `Closed`.
    DrainAndClose,
    /// Drop any buffered headers and transition shared storage to `Closed`.
    CloseAndDrop,
    /// Drop an unallocated sink without allocating.
    CloseUnallocated,
    /// No-op (invalid write, or write after `Closed`).
    Ignore,
}

/// Pure 21-row transition table of [`ResponseHeaderSink`] /
/// [`ResponseHeadersHandle`].
///
/// Every `(phase, event)` pair is decided here; matches `SinkTransition(p, ev)`
/// in `spec/ResponseHeaders.tla`.
pub(crate) const fn sink_transition(phase: SinkPhase, event: SinkEvent) -> (SinkPhase, SinkAction) {
    use SinkAction as A;
    use SinkEvent as E;
    use SinkPhase as P;
    match (phase, event) {
        (P::Unallocated, E::SinkWriteValid) => (P::Open, A::InitAndWrite),
        (P::Unallocated, E::SinkWriteInvalid) => (P::Unallocated, A::Ignore),
        (P::Unallocated, E::AcquireHandle) => (P::Open, A::InitHandle),
        (P::Unallocated, E::HandleWriteValid | E::HandleWriteInvalid) => {
            (P::Unallocated, A::Ignore)
        }
        (P::Unallocated, E::Drain) => (P::Closed, A::DrainEmpty),
        (P::Unallocated, E::DropSink) => (P::Closed, A::CloseUnallocated),

        (P::Open, E::SinkWriteValid | E::HandleWriteValid) => (P::Open, A::Write),
        (P::Open, E::SinkWriteInvalid | E::HandleWriteInvalid) => (P::Open, A::Ignore),
        (P::Open, E::AcquireHandle) => (P::Open, A::CloneHandle),
        (P::Open, E::Drain) => (P::Closed, A::DrainAndClose),
        (P::Open, E::DropSink) => (P::Closed, A::CloseAndDrop),

        (
            P::Closed,
            E::SinkWriteValid
            | E::SinkWriteInvalid
            | E::AcquireHandle
            | E::HandleWriteValid
            | E::HandleWriteInvalid
            | E::Drain
            | E::DropSink,
        ) => (P::Closed, A::Ignore),
    }
}

/// Shared backing state inside `Arc<Mutex<SinkStorage>>`.
///
/// Once the owning [`ResponseHeaderSink`] is drained or dropped while any
/// [`ResponseHeadersHandle`] clone remains alive, the state transitions to
/// [`SinkStorage::Closed`] so subsequent handle writes become zero-allocation
/// no-ops instead of accumulating unobserved headers.
#[derive(Debug)]
enum SinkStorage {
    Open(ResponseHeaders),
    Closed,
}

impl SinkStorage {
    #[inline]
    const fn phase(&self) -> SinkPhase {
        match self {
            Self::Open(_) => SinkPhase::Open,
            Self::Closed => SinkPhase::Closed,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        match self {
            Self::Open(headers) => headers.is_empty(),
            Self::Closed => true,
        }
    }

    #[inline]
    fn write_valid(&mut self, op: HeaderOp, name: Cow<'static, str>, value: Cow<'static, str>) {
        if let Self::Open(headers) = self {
            match op {
                HeaderOp::Set => headers.insert(name, value),
                HeaderOp::Append => headers.append(name, value),
            }
        }
    }
}

/// Lock shared header storage. Every critical section is a single `Vec`
/// update or phase transition, so a lock poisoned by a panicking resolver
/// elsewhere still holds consistent headers and is recovered rather than
/// panicking again.
#[inline]
fn lock(shared: &Mutex<SinkStorage>) -> MutexGuard<'_, SinkStorage> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Cloneable, `'static` handle to an execution's outgoing HTTP response
/// headers.
///
/// Obtain one via
/// [`ResolveContext::response_headers_handle`](crate::ResolveContext::response_headers_handle)
/// (or `Ctx::response_headers` in `artemis-server`) when an `async move`
/// resolver needs to attach response headers after an `.await`.
#[derive(Debug, Clone)]
pub struct ResponseHeadersHandle(Arc<Mutex<SinkStorage>>);

impl ResponseHeadersHandle {
    fn write(&self, op: HeaderOp, name: Cow<'static, str>, value: Cow<'static, str>) {
        let event = match validate_header(&name, &value) {
            HeaderValidity::Valid => SinkEvent::HandleWriteValid,
            HeaderValidity::Invalid => SinkEvent::HandleWriteInvalid,
        };
        if event == SinkEvent::HandleWriteInvalid {
            debug_assert_eq!(
                sink_transition(SinkPhase::Open, event).1,
                SinkAction::Ignore
            );
            return;
        }
        let mut guard = lock(&self.0);
        let (_, action) = sink_transition(guard.phase(), event);
        if action == SinkAction::Write {
            guard.write_valid(op, name, value);
        }
    }

    /// Set a response header (replacing any earlier value for the same name).
    ///
    /// Invalid header names/values and writes after the owning execution has
    /// finished or been cancelled are ignored without allocating.
    pub fn insert(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        self.write(HeaderOp::Set, name.into(), value.into());
    }

    /// Append a response header value without replacing earlier values.
    ///
    /// Invalid header names/values and writes after the owning execution has
    /// finished or been cancelled are ignored without allocating.
    pub fn append(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        self.write(HeaderOp::Append, name.into(), value.into());
    }
}

/// Execution-scoped collector for outgoing HTTP response headers emitted by
/// resolvers during execution.
///
/// The executor owns one sink per execution and exposes it via
/// [`ResolveContext::response_headers`](crate::ResolveContext::response_headers).
/// Backing storage is allocated lazily on the first valid header write or
/// [`ResponseHeaderSink::handle`] call, keeping the common zero-header path
/// completely allocation-free and lock-free.
#[derive(Debug, Default)]
pub struct ResponseHeaderSink {
    shared: OnceLock<Arc<Mutex<SinkStorage>>>,
}

impl ResponseHeaderSink {
    /// Create an empty sink (zero heap allocations).
    #[inline]
    pub const fn new() -> Self {
        Self {
            shared: OnceLock::new(),
        }
    }

    #[inline]
    fn phase(&self) -> SinkPhase {
        if self.shared.get().is_some() {
            SinkPhase::Open
        } else {
            SinkPhase::Unallocated
        }
    }

    #[inline]
    fn shared(&self) -> &Arc<Mutex<SinkStorage>> {
        self.shared
            .get_or_init(|| Arc::new(Mutex::new(SinkStorage::Open(ResponseHeaders::new()))))
    }

    fn write(&self, op: HeaderOp, name: Cow<'static, str>, value: Cow<'static, str>) {
        let event = match validate_header(&name, &value) {
            HeaderValidity::Valid => SinkEvent::SinkWriteValid,
            HeaderValidity::Invalid => SinkEvent::SinkWriteInvalid,
        };
        let (_, action) = sink_transition(self.phase(), event);
        match action {
            SinkAction::InitAndWrite | SinkAction::Write => {
                lock(self.shared()).write_valid(op, name, value);
            }
            SinkAction::Ignore => {}
            _ => unreachable!("unexpected SinkAction for sink write: {action:?}"),
        }
    }

    /// Set a response header (replacing any earlier value for the same name).
    ///
    /// Invalid HTTP header names or values are ignored without allocating or
    /// erasing prior valid headers.
    pub fn insert(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        self.write(HeaderOp::Set, name.into(), value.into());
    }

    /// Append a response header value without replacing earlier values.
    ///
    /// Invalid HTTP header names or values are ignored without allocating.
    pub fn append(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        self.write(HeaderOp::Append, name.into(), value.into());
    }

    /// Return a cloneable `'static` handle to this sink for moving into
    /// `async move` resolver futures.
    pub fn handle(&self) -> ResponseHeadersHandle {
        let (_, action) = sink_transition(self.phase(), SinkEvent::AcquireHandle);
        debug_assert!(matches!(
            action,
            SinkAction::InitHandle | SinkAction::CloneHandle
        ));
        ResponseHeadersHandle(Arc::clone(self.shared()))
    }

    /// Return `true` if no headers have been recorded yet.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.shared.get().is_none_or(|m| lock(m).is_empty())
    }

    /// Consume the sink and return all recorded response headers (zero
    /// allocations and zero locks when empty).
    ///
    /// Any outstanding [`ResponseHeadersHandle`] clones transition to the
    /// `Closed` phase so subsequent late writes become no-ops.
    #[inline]
    pub fn into_headers(mut self) -> ResponseHeaders {
        let (_, action) = sink_transition(self.phase(), SinkEvent::Drain);
        match action {
            SinkAction::DrainEmpty => ResponseHeaders::new(),
            SinkAction::DrainAndClose => {
                let Some(arc) = self.shared.take() else {
                    return ResponseHeaders::new();
                };
                let storage = match Arc::try_unwrap(arc) {
                    Ok(mutex) => mutex.into_inner().unwrap_or_else(PoisonError::into_inner),
                    Err(arc) => {
                        let mut guard = lock(&arc);
                        std::mem::replace(&mut *guard, SinkStorage::Closed)
                    }
                };
                match storage {
                    SinkStorage::Open(headers) => headers,
                    SinkStorage::Closed => ResponseHeaders::new(),
                }
            }
            _ => unreachable!("unexpected SinkAction for drain: {action:?}"),
        }
    }
}

impl Drop for ResponseHeaderSink {
    #[inline]
    fn drop(&mut self) {
        let (_, action) = sink_transition(self.phase(), SinkEvent::DropSink);
        if action == SinkAction::CloseAndDrop
            && let Some(arc) = self.shared.take()
            && Arc::strong_count(&arc) > 1
        {
            let mut guard = lock(&arc);
            *guard = SinkStorage::Closed;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_headers_and_sink_do_not_allocate() {
        let headers = ResponseHeaders::new();
        assert!(headers.is_empty());
        assert_eq!(headers.len(), 0);
        assert_eq!(headers.as_slice(), &[] as &[ResponseHeader]);
        assert_eq!(headers.get("cache-control"), None);

        let sink = ResponseHeaderSink::new();
        assert!(sink.is_empty());
        let drained = sink.into_headers();
        assert!(drained.is_empty());
        assert_eq!(drained, headers);
    }

    #[test]
    fn insert_replaces_case_insensitively_and_append_preserves_order() {
        let mut headers = ResponseHeaders::new();
        headers.append("Vary", "Accept-Encoding");
        headers.append("vary", "Origin");
        assert_eq!(
            headers.get_all("VARY").collect::<Vec<_>>(),
            vec!["Accept-Encoding", "Origin"]
        );

        headers.insert("Cache-Control", "max-age=60, public");
        headers.insert("cache-control", "max-age=10, private");
        assert_eq!(
            headers.get_all("Cache-Control").collect::<Vec<_>>(),
            vec!["max-age=10, private"]
        );
        assert_eq!(headers.len(), 3);

        // Removing all entries resets internal storage cleanly.
        assert!(headers.remove("vary"));
        assert!(!headers.remove("vary"));
        assert!(headers.remove("CACHE-CONTROL"));
        assert!(headers.is_empty());
        assert_eq!(headers, ResponseHeaders::new());
    }

    #[test]
    fn sink_and_handle_share_ordered_storage() {
        let sink = ResponseHeaderSink::new();
        sink.insert("x-step", "1");
        let handle = sink.handle();
        handle.append("x-tag", "a");
        sink.append("x-tag", "b");
        handle.insert("x-step", "2");

        let headers = sink.into_headers();
        assert_eq!(headers.get("x-step"), Some("2"));
        assert_eq!(headers.get_all("x-tag").collect::<Vec<_>>(), vec!["a", "b"]);
    }

    #[test]
    fn extend_from_respects_set_and_append() {
        let mut a = ResponseHeaders::new();
        a.insert("cache-control", "max-age=60, public");
        a.append("vary", "Accept");

        let mut b = ResponseHeaders::new();
        b.insert("Cache-Control", "no-store");
        b.append("Vary", "Origin");

        a.extend_from(b);
        assert_eq!(a.get("cache-control"), Some("no-store"));
        assert_eq!(
            a.get_all("vary").collect::<Vec<_>>(),
            vec!["Accept", "Origin"]
        );
    }

    #[test]
    fn handle_writes_after_into_headers_or_drop_do_not_leave_orphaned_headers() {
        // 1. After `into_headers()`, an outliving handle must NOT store unobserved entries.
        let sink = ResponseHeaderSink::new();
        sink.insert("x-before", "1");
        let handle = sink.handle();
        let drained = sink.into_headers();
        assert_eq!(drained.get("x-before"), Some("1"));

        handle.insert("x-after-drain", "2");
        handle.append("x-after-drain", "3");
        assert!(
            lock(&handle.0).is_empty(),
            "handle writes after into_headers must not accumulate orphaned headers"
        );

        // 2. After dropping sink without `into_headers()`, buffered entries are dropped
        //    and subsequent handle writes must NOT store unobserved entries.
        let sink2 = ResponseHeaderSink::new();
        sink2.insert("x-dropped", "1");
        let handle2 = sink2.handle();
        drop(sink2);
        handle2.insert("x-after-drop", "2");
        assert!(
            lock(&handle2.0).is_empty(),
            "dropping sink must close shared storage and reject subsequent handle writes"
        );
        assert_eq!(lock(&handle2.0).phase(), SinkPhase::Closed);
    }

    #[test]
    fn invalid_writes_do_not_allocate_and_boundary_validation_matches_rfc9110() {
        let sink = ResponseHeaderSink::new();
        sink.insert("bad name", "val");
        sink.append("x-hdr", "bad\r\nval");
        assert!(
            sink.shared.get().is_none(),
            "invalid writes on unallocated sink must not initialize OnceLock"
        );
        assert!(sink.is_empty());

        let mut headers = ResponseHeaders::new();
        headers.insert("", "ok");
        headers.insert("x-bad", "\x00");
        headers.insert("x-bad", "\x7f");
        headers.insert("x-bad", "non-ascii-\u{00e9}");
        headers.insert("x".repeat(MAX_HEADER_NAME_LEN + 1), "ok");
        assert!(headers.entries.is_none());

        // Valid RFC 9110 tchar name + empty/HTAB/SP/visible-ASCII value.
        assert!(is_valid_header_name("!#$%&'*+-.^_`|~09AZaz"));
        assert!(!is_valid_header_name(""));
        assert!(!is_valid_header_name("x:y"));
        assert!(!is_valid_header_name("x y"));
        assert!(is_valid_header_value(""));
        assert!(is_valid_header_value("a\tb ~!"));
        assert!(!is_valid_header_value("a\r\nb"));
        assert!(!is_valid_header_value("a\nb"));
        assert!(!is_valid_header_value("a\0b"));
        assert!(!is_valid_header_value("a\x7fb"));
        assert!(!is_valid_header_value("café"));

        headers.insert("x-empty", "");
        headers.append("x-tab", "a\tb");
        assert_eq!(headers.get("x-empty"), Some(""));
        assert_eq!(headers.get("x-tab"), Some("a\tb"));
    }

    #[test]
    fn header_entry_decision_agrees_with_spec_on_every_pair() {
        use HeaderOp as O;
        use HeaderValidity as V;
        use HeaderWriteAction as A;

        let table = [
            ((O::Set, V::Valid), A::ReplaceAndPush),
            ((O::Append, V::Valid), A::PushAppend),
            ((O::Set, V::Invalid), A::Reject),
            ((O::Append, V::Invalid), A::Reject),
        ];
        assert_eq!(table.len(), 4);
        for ((op, validity), expected) in table {
            assert_eq!(
                header_entry_decision(op, validity),
                expected,
                "mismatch for ({op:?}, {validity:?})"
            );
        }
    }

    #[test]
    fn sink_transition_agrees_with_spec_on_every_pair() {
        use SinkAction as A;
        use SinkEvent as E;
        use SinkPhase as P;

        let table = [
            (
                (P::Unallocated, E::SinkWriteValid),
                (P::Open, A::InitAndWrite),
            ),
            (
                (P::Unallocated, E::SinkWriteInvalid),
                (P::Unallocated, A::Ignore),
            ),
            ((P::Unallocated, E::AcquireHandle), (P::Open, A::InitHandle)),
            (
                (P::Unallocated, E::HandleWriteValid),
                (P::Unallocated, A::Ignore),
            ),
            (
                (P::Unallocated, E::HandleWriteInvalid),
                (P::Unallocated, A::Ignore),
            ),
            ((P::Unallocated, E::Drain), (P::Closed, A::DrainEmpty)),
            (
                (P::Unallocated, E::DropSink),
                (P::Closed, A::CloseUnallocated),
            ),
            ((P::Open, E::SinkWriteValid), (P::Open, A::Write)),
            ((P::Open, E::SinkWriteInvalid), (P::Open, A::Ignore)),
            ((P::Open, E::AcquireHandle), (P::Open, A::CloneHandle)),
            ((P::Open, E::HandleWriteValid), (P::Open, A::Write)),
            ((P::Open, E::HandleWriteInvalid), (P::Open, A::Ignore)),
            ((P::Open, E::Drain), (P::Closed, A::DrainAndClose)),
            ((P::Open, E::DropSink), (P::Closed, A::CloseAndDrop)),
            ((P::Closed, E::SinkWriteValid), (P::Closed, A::Ignore)),
            ((P::Closed, E::SinkWriteInvalid), (P::Closed, A::Ignore)),
            ((P::Closed, E::AcquireHandle), (P::Closed, A::Ignore)),
            ((P::Closed, E::HandleWriteValid), (P::Closed, A::Ignore)),
            ((P::Closed, E::HandleWriteInvalid), (P::Closed, A::Ignore)),
            ((P::Closed, E::Drain), (P::Closed, A::Ignore)),
            ((P::Closed, E::DropSink), (P::Closed, A::Ignore)),
        ];
        assert_eq!(table.len(), 21);
        for ((phase, event), expected) in table {
            assert_eq!(
                sink_transition(phase, event),
                expected,
                "mismatch for ({phase:?}, {event:?})"
            );
        }
    }
}
