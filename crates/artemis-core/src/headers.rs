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
    pub fn insert(
        &mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        let name = name.into();
        let value = value.into();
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

    /// Append a header value without removing prior entries for the same name,
    /// marking it [`HeaderOp::Append`].
    pub fn append(
        &mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        let vec = self
            .entries
            .get_or_insert_with(|| Box::new(Vec::with_capacity(2)));
        vec.push(ResponseHeader {
            name: name.into(),
            value: value.into(),
            op: HeaderOp::Append,
        });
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

/// Lock shared header storage. Every critical section is a single `Vec`
/// update, so a lock poisoned by a panicking resolver elsewhere still holds
/// consistent headers and is recovered rather than panicking again.
#[inline]
fn lock(shared: &Mutex<ResponseHeaders>) -> MutexGuard<'_, ResponseHeaders> {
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
pub struct ResponseHeadersHandle(Arc<Mutex<ResponseHeaders>>);

impl ResponseHeadersHandle {
    /// Set a response header (replacing any earlier value for the same name).
    pub fn insert(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        lock(&self.0).insert(name, value);
    }

    /// Append a response header value without replacing earlier values.
    pub fn append(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        lock(&self.0).append(name, value);
    }
}

/// Execution-scoped collector for outgoing HTTP response headers emitted by
/// resolvers during execution.
///
/// The executor owns one sink per execution and exposes it via
/// [`ResolveContext::response_headers`](crate::ResolveContext::response_headers).
/// Backing storage is allocated lazily on the first header write or
/// [`ResponseHeaderSink::handle`] call, keeping the common zero-header path
/// completely allocation-free and lock-free.
#[derive(Debug, Default)]
pub struct ResponseHeaderSink {
    shared: OnceLock<Arc<Mutex<ResponseHeaders>>>,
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
    fn shared(&self) -> &Arc<Mutex<ResponseHeaders>> {
        self.shared
            .get_or_init(|| Arc::new(Mutex::new(ResponseHeaders::new())))
    }

    /// Set a response header (replacing any earlier value for the same name).
    pub fn insert(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        lock(self.shared()).insert(name, value);
    }

    /// Append a response header value without replacing earlier values.
    pub fn append(&self, name: impl Into<Cow<'static, str>>, value: impl Into<Cow<'static, str>>) {
        lock(self.shared()).append(name, value);
    }

    /// Return a cloneable `'static` handle to this sink for moving into
    /// `async move` resolver futures.
    pub fn handle(&self) -> ResponseHeadersHandle {
        ResponseHeadersHandle(Arc::clone(self.shared()))
    }

    /// Return `true` if no headers have been recorded yet.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.shared.get().is_none_or(|m| lock(m).is_empty())
    }

    /// Consume the sink and return all recorded response headers (zero
    /// allocations and zero locks when empty).
    #[inline]
    pub fn into_headers(self) -> ResponseHeaders {
        let Some(arc) = self.shared.into_inner() else {
            return ResponseHeaders::new();
        };
        match Arc::try_unwrap(arc) {
            Ok(mutex) => mutex.into_inner().unwrap_or_else(PoisonError::into_inner),
            Err(arc) => std::mem::take(&mut *lock(&arc)),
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
}
