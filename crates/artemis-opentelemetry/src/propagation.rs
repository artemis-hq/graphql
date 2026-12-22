//! W3C Trace Context propagation, transport-side HTTP extraction helpers, and
//! resolver context access using only the `opentelemetry` API crate.

use std::str::FromStr;
use std::sync::OnceLock;

use artemis_core::RequestData;
use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry::{Context, global};

use crate::lifecycle::{
    ExtractDecision, ExtractFacts, ParentContextFacts, ParentContextSource, extract_decision,
    parent_context_source,
};

const SUPPORTED_VERSION: u8 = 0;
const MAX_VERSION: u8 = 254;
const TRACEPARENT_HEADER: &str = "traceparent";
const TRACESTATE_HEADER: &str = "tracestate";
#[cfg(feature = "http")]
const TRACEPARENT_HEADER_NAME: http::header::HeaderName =
    http::header::HeaderName::from_static(TRACEPARENT_HEADER);
#[cfg(feature = "http")]
const TRACESTATE_HEADER_NAME: http::header::HeaderName =
    http::header::HeaderName::from_static(TRACESTATE_HEADER);

static TRACE_CONTEXT_FIELDS: OnceLock<[String; 2]> = OnceLock::new();

fn trace_context_fields() -> &'static [String; 2] {
    TRACE_CONTEXT_FIELDS
        .get_or_init(|| [TRACEPARENT_HEADER.to_owned(), TRACESTATE_HEADER.to_owned()])
}

/// Incoming parent OpenTelemetry [`Context`] attached to a GraphQL request's
/// [`RequestData`] (or `artemis_server::Request::data`) by the transport.
///
/// Instrumentations never read HTTP headers directly. Instead, the transport's
/// context hook (for example `artemis_axum::GraphQL::context`) extracts the
/// incoming trace context from the HTTP request headers via
/// [`Self::from_headers`] (or [`Self::extract`] for non-HTTP transports)
/// and inserts the resulting `ParentTraceContext` into request data.
#[derive(Debug, Clone)]
pub struct ParentTraceContext(Context);

impl ParentTraceContext {
    /// Wrap an OpenTelemetry [`Context`] as the incoming parent trace context.
    #[inline]
    pub const fn new(context: Context) -> Self {
        Self(context)
    }

    /// Extract a [`ParentTraceContext`] from any [`Extractor`] using the
    /// registered global [`TextMapPropagator`], falling back to
    /// [`W3cTraceContextPropagator`] when no global propagator yields a valid
    /// span context.
    ///
    /// When the carrier yields a valid span context, the returned
    /// [`ParentTraceContext`] is built on top of the ambient
    /// [`Context::current()`], preserving any custom context values or baggage
    /// already attached to it.
    ///
    /// Returns `None` if no valid span context was extracted from `extractor`
    /// (including when the ambient [`Context::current()`] already carries a
    /// valid span), so callers can avoid inserting anything into request data
    /// and let request execution fall back to the ambient context.
    pub fn extract(extractor: &dyn Extractor) -> Option<Self> {
        let ambient = Context::current();
        let global_result =
            global::get_text_map_propagator(|p| Self::extract_from_ambient(&ambient, extractor, p));
        if global_result.is_some() {
            return global_result;
        }
        W3cTraceContextPropagator::extract_span_context(extractor)
            .map(|sc| Self(ambient.with_remote_span_context(sc)))
    }

    /// Extract a [`ParentTraceContext`] from any [`Extractor`] using an
    /// explicit [`TextMapPropagator`].
    ///
    /// When `propagator` extracts a valid span context from `extractor`, the
    /// returned [`ParentTraceContext`] is built on top of the ambient
    /// [`Context::current()`], preserving any custom context values or baggage
    /// already attached to it.
    ///
    /// Returns `None` if `propagator` does not extract a valid span context
    /// from `extractor` (including when the ambient [`Context::current()`]
    /// already carries a valid span).
    pub fn extract_with(
        extractor: &dyn Extractor,
        propagator: &dyn TextMapPropagator,
    ) -> Option<Self> {
        let ambient = Context::current();
        Self::extract_from_ambient(&ambient, extractor, propagator)
    }

    fn extract_from_ambient(
        ambient: &Context,
        extractor: &dyn Extractor,
        propagator: &dyn TextMapPropagator,
    ) -> Option<Self> {
        let extracted = propagator.extract_with_context(ambient, extractor);
        let facts = {
            let ext_span = extracted.span();
            let ext_sc = ext_span.span_context();
            let extracted_valid = ext_sc.is_valid();
            let amb_span = ambient.span();
            let amb_sc = amb_span.span_context();
            let ambient_valid = amb_sc.is_valid();
            ExtractFacts {
                extracted_valid,
                ambient_valid,
                differs_from_ambient: extracted_valid && ambient_valid && ext_sc != amb_sc,
            }
        };
        match extract_decision(facts) {
            ExtractDecision::Accept => Some(Self(extracted)),
            ExtractDecision::Reject => None,
            ExtractDecision::ProbeEmpty => {
                // Temporarily attach an empty context while probing because
                // `opentelemetry::trace::noop::NoopTextMapPropagator::extract_with_context`
                // ignores its `cx` argument and returns `Context::current()`.
                let _empty_guard = Context::new().attach();
                let probe = propagator.extract_with_context(&Context::new(), extractor);
                probe
                    .span()
                    .span_context()
                    .is_valid()
                    .then_some(Self(extracted))
            }
        }
    }

    /// Extract a [`ParentTraceContext`] from HTTP request headers (for example
    /// in `artemis_axum::GraphQL::context` or `GraphQLWs::on_operation`) using the
    /// global [`TextMapPropagator`], falling back to
    /// [`W3cTraceContextPropagator`].
    ///
    /// When a valid trace context header is present, the returned
    /// [`ParentTraceContext`] is built on top of the ambient
    /// [`Context::current()`], preserving any custom context values or baggage
    /// already attached to it.
    ///
    /// Returns `None` when no valid trace context header (such as W3C
    /// `traceparent`) is present, even if the ambient [`Context::current()`]
    /// already carries a valid span.
    #[cfg(feature = "http")]
    pub fn from_headers(headers: &http::HeaderMap) -> Option<Self> {
        Self::extract(&HeaderMapExtractor(headers))
    }

    /// Extract a [`ParentTraceContext`] from HTTP request headers using an
    /// explicit [`TextMapPropagator`].
    ///
    /// When `propagator` extracts a valid span context from `headers`, the
    /// returned [`ParentTraceContext`] is built on top of the ambient
    /// [`Context::current()`], preserving any custom context values or baggage
    /// already attached to it.
    ///
    /// Returns `None` when `propagator` does not extract a valid span context
    /// from `headers`, even if the ambient [`Context::current()`] already
    /// carries a valid span.
    #[cfg(feature = "http")]
    pub fn from_headers_with(
        headers: &http::HeaderMap,
        propagator: &dyn TextMapPropagator,
    ) -> Option<Self> {
        Self::extract_with(&HeaderMapExtractor(headers), propagator)
    }

    /// Borrow the wrapped OpenTelemetry [`Context`].
    #[inline]
    pub const fn context(&self) -> &Context {
        &self.0
    }

    /// Unwrap the inner OpenTelemetry [`Context`].
    #[inline]
    pub fn into_inner(self) -> Context {
        self.0
    }
}

impl From<Context> for ParentTraceContext {
    #[inline]
    fn from(context: Context) -> Self {
        Self(context)
    }
}

/// [`Extractor`] adapter over [`http::HeaderMap`] for transport-side context
/// propagation.
#[cfg(feature = "http")]
#[derive(Debug, Clone, Copy)]
pub struct HeaderMapExtractor<'a>(pub &'a http::HeaderMap);

#[cfg(feature = "http")]
impl Extractor for HeaderMapExtractor<'_> {
    #[inline]
    fn get(&self, key: &str) -> Option<&str> {
        let value = match key {
            TRACEPARENT_HEADER => self.0.get(&TRACEPARENT_HEADER_NAME),
            TRACESTATE_HEADER => self.0.get(&TRACESTATE_HEADER_NAME),
            _ => self.0.get(key),
        };
        value.and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .map(http::header::HeaderName::as_str)
            .collect()
    }
}

/// Pure `opentelemetry`-API implementation of the W3C Trace Context
/// (`traceparent` and `tracestate`) [`TextMapPropagator`].
///
/// Follows the W3C Trace Context specification so `artemis-opentelemetry` can
/// extract incoming `traceparent` headers without requiring the user to depend
/// on or register a specific SDK propagator globally.
#[derive(Debug, Clone, Copy, Default)]
pub struct W3cTraceContextPropagator;

impl W3cTraceContextPropagator {
    /// Create a new W3C Trace Context propagator.
    pub const fn new() -> Self {
        Self
    }

    fn extract_span_context(extractor: &dyn Extractor) -> Option<SpanContext> {
        let header = extractor.get(TRACEPARENT_HEADER)?.as_bytes().trim_ascii();
        let (trace_id, span_id, trace_flags) = parse_traceparent_bytes(header)?;

        let trace_state = extractor
            .get(TRACESTATE_HEADER)
            .and_then(|s| TraceState::from_str(s).ok())
            .unwrap_or_default();

        Some(SpanContext::new(
            trace_id,
            span_id,
            trace_flags,
            true,
            trace_state,
        ))
    }
}

/// Lowercase hex nibble lookup (`0..=15` for `0-9` / `a-f`, `0xFF` otherwise).
const HEX_NIBBLE: [u8; 256] = {
    let mut table = [0xFFu8; 256];
    let mut i = 0;
    while i < 10 {
        table[(b'0' + i) as usize] = i;
        i += 1;
    }
    let mut j = 0;
    while j < 6 {
        table[(b'a' + j) as usize] = 10 + j;
        j += 1;
    }
    table
};

/// Two-character lowercase hex encodings for every byte `0x00..=0xff`.
const HEX_BYTE_PAIRS: &str = "000102030405060708090a0b0c0d0e0f\
    101112131415161718191a1b1c1d1e1f\
    202122232425262728292a2b2c2d2e2f\
    303132333435363738393a3b3c3d3e3f\
    404142434445464748494a4b4c4d4e4f\
    505152535455565758595a5b5c5d5e5f\
    606162636465666768696a6b6c6d6e6f\
    707172737475767778797a7b7c7d7e7f\
    808182838485868788898a8b8c8d8e8f\
    909192939495969798999a9b9c9d9e9f\
    a0a1a2a3a4a5a6a7a8a9aaabacadaeaf\
    b0b1b2b3b4b5b6b7b8b9babbbcbdbebf\
    c0c1c2c3c4c5c6c7c8c9cacbcccdcecf\
    d0d1d2d3d4d5d6d7d8d9dadbdcdddedf\
    e0e1e2e3e4e5e6e7e8e9eaebecedeeef\
    f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff";

/// Single-pass W3C `traceparent` parser implementing the exact positional
/// syntax proved equivalent to `spec/Traceparent.tla` (`AcceptsIffWellFormed`):
/// `2HEX "-" 32HEX "-" 16HEX "-" 2HEX`, optionally followed by `"-"` and
/// trailing extension bytes for versions `> 00`.
#[inline]
fn parse_traceparent_bytes(header: &[u8]) -> Option<(TraceId, SpanId, TraceFlags)> {
    let (prefix, rest) = header.split_first_chunk::<55>()?;
    if prefix[2] != b'-' || prefix[35] != b'-' || prefix[52] != b'-' {
        return None;
    }
    let extended = match rest {
        [] => false,
        [b'-', ..] => true,
        _ => return None,
    };

    let v0 = HEX_NIBBLE[usize::from(prefix[0])];
    let v1 = HEX_NIBBLE[usize::from(prefix[1])];
    if ((v0 | v1) & 0xF0) != 0 {
        return None;
    }
    let version = (v0 << 4) | v1;
    if version > MAX_VERSION || (version == SUPPORTED_VERSION && extended) {
        return None;
    }

    let mut err = 0u8;
    let mut trace_bytes = [0u8; 16];
    for (i, dst) in trace_bytes.iter_mut().enumerate() {
        let hi = HEX_NIBBLE[usize::from(prefix[3 + i * 2])];
        let lo = HEX_NIBBLE[usize::from(prefix[4 + i * 2])];
        err |= hi | lo;
        *dst = (hi << 4) | lo;
    }
    let mut span_bytes = [0u8; 8];
    for (i, dst) in span_bytes.iter_mut().enumerate() {
        let hi = HEX_NIBBLE[usize::from(prefix[36 + i * 2])];
        let lo = HEX_NIBBLE[usize::from(prefix[37 + i * 2])];
        err |= hi | lo;
        *dst = (hi << 4) | lo;
    }
    let f0 = HEX_NIBBLE[usize::from(prefix[53])];
    let f1 = HEX_NIBBLE[usize::from(prefix[54])];
    err |= f0 | f1;
    if (err & 0xF0) != 0
        || u128::from_ne_bytes(trace_bytes) == 0
        || u64::from_ne_bytes(span_bytes) == 0
    {
        return None;
    }

    let trace_id = TraceId::from_bytes(trace_bytes);
    let span_id = SpanId::from_bytes(span_bytes);
    let flags = (f0 << 4) | f1;
    let trace_flags = TraceFlags::new(flags) & TraceFlags::SAMPLED;
    Some((trace_id, span_id, trace_flags))
}

#[cfg(test)]
mod traceparent_spec_tests {
    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum TraceparentPhase {
        Version(u8),
        TraceId(u8),
        ParentId(u8),
        Flags(u8),
        Extension,
        Reject,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum TraceparentByte {
        Hex,
        Dash,
        Other,
    }

    const fn traceparent_step(phase: TraceparentPhase, byte: TraceparentByte) -> TraceparentPhase {
        use TraceparentByte as B;
        use TraceparentPhase as P;
        match (phase, byte) {
            (P::Version(n), B::Hex) if n < 2 => P::Version(n + 1),
            (P::Version(2), B::Dash) => P::TraceId(0),
            (P::TraceId(n), B::Hex) if n < 32 => P::TraceId(n + 1),
            (P::TraceId(32), B::Dash) => P::ParentId(0),
            (P::ParentId(n), B::Hex) if n < 16 => P::ParentId(n + 1),
            (P::ParentId(16), B::Dash) => P::Flags(0),
            (P::Flags(n), B::Hex) if n < 2 => P::Flags(n + 1),
            (P::Flags(2), B::Dash) | (P::Extension, _) => P::Extension,
            _ => P::Reject,
        }
    }

    const fn classify(byte: u8) -> TraceparentByte {
        match byte {
            b'0'..=b'9' | b'a'..=b'f' => TraceparentByte::Hex,
            b'-' => TraceparentByte::Dash,
            _ => TraceparentByte::Other,
        }
    }

    fn scan_traceparent(header: &[u8]) -> TraceparentPhase {
        let mut phase = TraceparentPhase::Version(0);
        for &byte in header {
            phase = traceparent_step(phase, classify(byte));
            if phase == TraceparentPhase::Reject || phase == TraceparentPhase::Extension {
                break;
            }
        }
        phase
    }

    #[test]
    fn fast_parser_matches_tla_scanner_syntax_at_every_position() {
        let base = *b"01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        assert!(parse_traceparent_bytes(&base).is_some());
        assert_eq!(scan_traceparent(&base), TraceparentPhase::Flags(2));

        // Perturb every single position with a non-matching byte class.
        for pos in 0..base.len() {
            for &ch in b"-0Ag+ " {
                let mut mutated = base;
                mutated[pos] = ch;
                let spec_ok = matches!(
                    scan_traceparent(&mutated),
                    TraceparentPhase::Flags(2) | TraceparentPhase::Extension
                );
                assert_eq!(
                    parse_traceparent_bytes(&mutated).is_some(),
                    spec_ok,
                    "mismatch at pos {pos} byte {:?}",
                    ch as char
                );
            }
        }
        // Truncations and extensions.
        for len in 0..base.len() {
            assert!(parse_traceparent_bytes(&base[..len]).is_none());
        }
        let mut ext_ok = base.to_vec();
        ext_ok.extend_from_slice(b"-foo");
        assert!(parse_traceparent_bytes(&ext_ok).is_some());
        assert_eq!(scan_traceparent(&ext_ok), TraceparentPhase::Extension);

        let mut ext_bad = base.to_vec();
        ext_bad.push(b'x');
        assert!(parse_traceparent_bytes(&ext_bad).is_none());
        assert_eq!(scan_traceparent(&ext_bad), TraceparentPhase::Reject);
    }
}

impl TextMapPropagator for W3cTraceContextPropagator {
    fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
        let span = cx.span();
        let sc = span.span_context();
        if sc.is_valid() {
            let mut out = String::with_capacity(55);
            out.push_str("00-");
            for b in sc.trace_id().to_bytes() {
                let i = usize::from(b) * 2;
                out.push_str(&HEX_BYTE_PAIRS[i..i + 2]);
            }
            out.push('-');
            for b in sc.span_id().to_bytes() {
                let i = usize::from(b) * 2;
                out.push_str(&HEX_BYTE_PAIRS[i..i + 2]);
            }
            out.push_str(if sc.is_sampled() { "-01" } else { "-00" });
            injector.set(TRACEPARENT_HEADER, out);
            let ts = sc.trace_state().header();
            if !ts.is_empty() {
                injector.set(TRACESTATE_HEADER, ts);
            }
        }
    }

    fn extract_with_context(&self, cx: &Context, extractor: &dyn Extractor) -> Context {
        Self::extract_span_context(extractor)
            .map_or_else(|| cx.clone(), |sc| cx.with_remote_span_context(sc))
    }

    fn fields(&self) -> FieldIter<'_> {
        FieldIter::new(trace_context_fields())
    }
}

/// Request-scoped wrapper stored in [`RequestData`] by
/// [`crate::OpenTelemetryInstrumentation`] so resolvers can read the request's
/// OpenTelemetry [`Context`] explicitly (via `ctx.data::<RequestTraceContext>()`
/// in `artemis-server` or [`request_context`] in `artemis-core`) even without
/// task-local lookup.
#[derive(Debug, Clone)]
pub struct RequestTraceContext(pub(crate) Context);

impl RequestTraceContext {
    /// The request-level OpenTelemetry [`Context`].
    #[inline]
    pub const fn context(&self) -> &Context {
        &self.0
    }

    /// The request-level [`SpanContext`].
    #[inline]
    pub fn span_context(&self) -> SpanContext {
        self.0.span().span_context().clone()
    }
}

/// Resolve the parent [`Context`] for a GraphQL request from its typed
/// [`RequestData`] or ambient task context (`spec/ParentContext.tla`).
///
/// Lookup order:
/// 1. A [`ParentTraceContext`] attached to [`RequestData`] by the transport's
///    context hook.
/// 2. A raw [`opentelemetry::Context`] attached to [`RequestData`].
/// 3. The ambient [`Context::current()`] (preserving any active span,
///    `is_telemetry_suppressed()`, baggage, or custom values; an empty root
///    context when nothing is attached).
pub(crate) fn resolve_parent_context(data: &RequestData) -> Context {
    let parent_trace = data.get::<ParentTraceContext>();
    let raw_cx = if parent_trace.is_none() {
        data.get::<Context>()
    } else {
        None
    };
    match parent_context_source(ParentContextFacts {
        has_parent_trace_context: parent_trace.is_some(),
        has_raw_context: raw_cx.is_some(),
    }) {
        ParentContextSource::ParentTraceContext => parent_trace
            .expect("checked by parent_context_source")
            .0
            .clone(),
        ParentContextSource::RawContext => {
            raw_cx.expect("checked by parent_context_source").clone()
        }
        ParentContextSource::Ambient => Context::current(),
    }
}

/// Return the currently active OpenTelemetry [`Context`] inside a resolver
/// (the active field span when field spans are enabled, otherwise the
/// `graphql.execute` / `graphql.subscription.event` / `graphql.subscribe`
/// span).
#[inline]
pub fn current_context() -> Context {
    Context::current()
}

/// Return the currently active [`SpanContext`] inside a resolver so outbound
/// HTTP/gRPC/DB calls can link themselves as children of the GraphQL span.
#[inline]
pub fn current_span_context() -> SpanContext {
    let cx = Context::current();
    cx.span().span_context().clone()
}

/// Return the request-level OpenTelemetry [`Context`] stored in
/// [`RequestData`] (for example when spawning detached background work that
/// does not inherit task-local context).
#[inline]
pub fn request_context(data: &RequestData) -> Option<&Context> {
    data.get::<RequestTraceContext>().map(|r| &r.0)
}

/// Inject the current span context into an outbound carrier (`Injector`) using
/// the global [`TextMapPropagator`], falling back to [`W3cTraceContextPropagator`]
/// when no global propagator writes headers.
pub fn inject_current_context(injector: &mut dyn Injector) {
    let cx = Context::current();
    let mut probe = ProbeInjector {
        inner: injector,
        wrote: false,
    };
    global::get_text_map_propagator(|p| p.inject_context(&cx, &mut probe));
    if !probe.wrote {
        W3cTraceContextPropagator::new().inject_context(&cx, injector);
    }
}

struct ProbeInjector<'a> {
    inner: &'a mut dyn Injector,
    wrote: bool,
}

impl Injector for ProbeInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.wrote = true;
        self.inner.set(key, value);
    }
}
