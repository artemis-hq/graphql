//! The `graphql-transport-ws` messages: decoding what a client sends and
//! encoding what the server sends, with `artemis-core`'s JSON (no serde).
//!
//! "PROTOCOL.md" is the protocol document of the `graphql-ws` library
//! (<https://github.com/enisdenjo/graphql-ws/blob/master/PROTOCOL.md>); the
//! validation rules follow that library's `validateMessage`
//! (`src/common.ts`).

use std::borrow::Cow;

use artemis_core::json::{self, TopLevel};
use artemis_core::{GraphQLError, OrderedMap, Value};
use artemis_server::Response;
use axum::extract::ws::Utf8Bytes;

use crate::frame_buf::{FrameBuf, ReservePolicy};
use crate::params::{Params, has_persisted_identifier};

/// A message a client may send (PROTOCOL.md "Message types": the ones
/// marked "Client -> Server" or bidirectional).
#[derive(Debug)]
pub(crate) enum ClientMessage<'a> {
    /// `connection_init`, with its optional payload object.
    ConnectionInit(Option<OrderedMap<String, Value>>),
    /// `ping`, with its optional payload (echoed in the `pong`).
    Ping(Option<OrderedMap<String, Value>>),
    /// `pong` (a reply or a unidirectional heartbeat; ignored).
    Pong,
    /// `subscribe`: a GraphQL request under a client-chosen id.
    Subscribe { id: Cow<'a, str>, params: Params },
    /// `complete`: the client stopped listening to `id`.
    Complete { id: Cow<'a, str> },
}

/// Why a client message is invalid (PROTOCOL.md "Invalid message": close
/// with `4400: <error-message>`); the text is that message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Invalid(pub(crate) String);

fn invalid(message: impl Into<String>) -> Invalid {
    Invalid(message.into())
}

/// Decode one text (or binary, UTF-8) frame.
pub(crate) fn decode(frame: &[u8]) -> Result<ClientMessage<'_>, Invalid> {
    if let Some(fast) = decode_fast(frame) {
        return fast;
    }
    decode_general(frame)
}

/// Fast paths for compact, unescaped client frames: avoids allocating a
/// `String` for `"type"`, borrows `id` on `complete`, and decodes
/// `subscribe`'s `payload` directly with [`json::parse_object_members`]
/// without building an intermediate `Value::Object`.
///
/// Returns `None` for any frame that does not match a canonical compact shape
/// (or fails JSON syntax inside `payload`), falling back to [`decode_general`]
/// so every error message and edge case is identical.
fn decode_fast(frame: &[u8]) -> Option<Result<ClientMessage<'_>, Invalid>> {
    match frame {
        br#"{"type":"ping"}"# => return Some(Ok(ClientMessage::Ping(None))),
        br#"{"type":"pong"}"# => return Some(Ok(ClientMessage::Pong)),
        br#"{"type":"connection_init"}"# => return Some(Ok(ClientMessage::ConnectionInit(None))),
        _ => {}
    }

    // Compact `complete`: `{"id":"<plain>","type":"complete"}` or
    // `{"type":"complete","id":"<plain>"}`.
    if let Some(rest) = frame.strip_prefix(br#"{"id":""#)
        && let Some(id_bytes) = rest.strip_suffix(br#"","type":"complete"}"#)
        && let Some(id) = plain_non_empty_str(id_bytes)
    {
        return Some(Ok(ClientMessage::Complete {
            id: Cow::Borrowed(id),
        }));
    }
    if let Some(rest) = frame.strip_prefix(br#"{"type":"complete","id":""#)
        && let Some(id_bytes) = rest.strip_suffix(br#""}"#)
        && let Some(id) = plain_non_empty_str(id_bytes)
    {
        return Some(Ok(ClientMessage::Complete {
            id: Cow::Borrowed(id),
        }));
    }

    // Compact `subscribe`: `{"id":"<plain>","type":"subscribe","payload":{...}}`
    // or `{"type":"subscribe","id":"<plain>","payload":{...}}`.
    if !frame.ends_with(b"}") {
        return None;
    }
    let (id, payload_slice) = if let Some(rest) = frame.strip_prefix(br#"{"id":""#) {
        let quote = rest.iter().position(|&b| b == b'"')?;
        let id = plain_non_empty_str(&rest[..quote])?;
        let after = rest[quote..].strip_prefix(br#"","type":"subscribe","payload":"#)?;
        (id, &after[..after.len() - 1])
    } else {
        let rest = frame.strip_prefix(br#"{"type":"subscribe","id":""#)?;
        let quote = rest.iter().position(|&b| b == b'"')?;
        let id = plain_non_empty_str(&rest[..quote])?;
        let after = rest[quote..].strip_prefix(br#"","payload":"#)?;
        (id, &after[..after.len() - 1])
    };
    if !payload_slice.starts_with(b"{") {
        return None;
    }
    let params = decode_subscribe_payload_members(payload_slice)?;
    Some(params.map(|params| ClientMessage::Subscribe {
        id: Cow::Borrowed(id),
        params,
    }))
}

/// `Some(s)` when `bytes` is non-empty valid UTF-8 with no JSON string
/// characters that require escaping (`"`, `\`, or control chars `< 0x20`).
fn plain_non_empty_str(bytes: &[u8]) -> Option<&str> {
    if bytes.is_empty() || bytes.iter().any(|&b| b == b'"' || b == b'\\' || b < 0x20) {
        return None;
    }
    std::str::from_utf8(bytes).ok()
}

/// Decode a `subscribe` payload JSON object directly into [`Params`] via
/// [`json::parse_object_members`], keeping the same member-order validation
/// semantics as [`subscribe_payload`] (repeated keys keep first-appearance
/// type-error order and last value). Returns `None` on JSON syntax errors
/// (including extra top-level members after `payload`) so the caller falls
/// back to [`decode_general`].
fn decode_subscribe_payload_members(payload: &[u8]) -> Option<Result<Params, Invalid>> {
    let mut params = Params::default();
    let mut order = [0u8; 5];
    let mut seen = 0usize;
    let mut seen_mask = 0u8;
    let mut bad_mask = 0u8;
    let mut has_query = false;
    let top = json::parse_object_members(payload, |key, value| {
        let idx: u8 = match key {
            "query" => 0,
            "operationName" => 1,
            "variables" => 2,
            "extensions" => 3,
            "documentId" => 4,
            _ => return,
        };
        let bit = 1u8 << idx;
        if seen_mask & bit == 0 {
            seen_mask |= bit;
            order[seen] = idx;
            seen += 1;
        }
        bad_mask &= !bit;
        match idx {
            0 => match value {
                Value::String(q) => {
                    params.query = q;
                    has_query = true;
                }
                Value::Null => {
                    params.query.clear();
                    has_query = false;
                }
                _ => bad_mask |= bit,
            },
            1 => match value {
                Value::String(name) => params.operation_name = Some(name),
                Value::Null => params.operation_name = None,
                _ => bad_mask |= bit,
            },
            2 => match value {
                Value::Object(map) => params.variables = map,
                Value::Null => params.variables = OrderedMap::new(),
                _ => bad_mask |= bit,
            },
            3 => match value {
                Value::Object(map) => params.extensions = map,
                Value::Null => params.extensions = OrderedMap::new(),
                _ => bad_mask |= bit,
            },
            _ => match value {
                Value::String(id) => params.document_id = (!id.is_empty()).then_some(id),
                Value::Null => params.document_id = None,
                _ => bad_mask |= bit,
            },
        }
    })
    .ok()?;
    if top != TopLevel::Object {
        return None;
    }
    if bad_mask != 0 {
        return Some(Err(first_subscribe_type_error(&order[..seen], bad_mask)));
    }
    if !has_query && !has_persisted_identifier(params.document_id.as_deref(), &params.extensions) {
        return Some(Err(invalid(
            "Subscribe message payload 'query' property must be a string",
        )));
    }
    Some(Ok(params))
}

#[cold]
fn first_subscribe_type_error(order: &[u8], bad_mask: u8) -> Invalid {
    for &idx in order {
        if bad_mask & (1u8 << idx) != 0 {
            return match idx {
                0 => invalid("Subscribe message payload 'query' property must be a string"),
                1 => invalid(
                    "Subscribe message payload 'operationName' property must be a string or null",
                ),
                2 => invalid(
                    "Subscribe message payload 'variables' property must be an object or null",
                ),
                3 => invalid(
                    "Subscribe message payload 'extensions' property must be an object or null",
                ),
                _ => invalid(
                    "Subscribe message payload 'documentId' property must be a string or null",
                ),
            };
        }
    }
    unreachable!("bad_mask is non-zero so at least one seen key is bad")
}

fn decode_general(frame: &[u8]) -> Result<ClientMessage<'_>, Invalid> {
    let mut kind = None;
    let mut id = None;
    let mut payload = None;
    let top = json::parse_object_members(frame, |key, value| match key {
        "type" => kind = Some(value),
        "id" => id = Some(value),
        "payload" => payload = Some(value),
        _ => {}
    })
    .map_err(|e| invalid(format!("Message is not valid JSON: {e}")))?;
    if top != TopLevel::Object {
        return Err(invalid("Message must be a JSON object"));
    }
    let Some(Value::String(kind)) = kind else {
        return Err(invalid("Message is missing the 'type' property"));
    };
    match kind.as_str() {
        "connection_init" => Ok(ClientMessage::ConnectionInit(optional_object(payload)?)),
        "ping" => Ok(ClientMessage::Ping(optional_object(payload)?)),
        "pong" => optional_object(payload).map(|_| ClientMessage::Pong),
        "subscribe" => {
            let id = Cow::Owned(operation_id(id)?);
            let params = subscribe_payload(payload)?;
            Ok(ClientMessage::Subscribe { id, params })
        }
        "complete" => Ok(ClientMessage::Complete {
            id: Cow::Owned(operation_id(id)?),
        }),
        "connection_ack" | "next" | "error" => Err(invalid(format!(
            "Unexpected message of type '{kind}' from a client"
        ))),
        _ => Err(invalid("Invalid message 'type' property")),
    }
}

/// `payload?: Record<string, unknown> | null`.
fn optional_object(payload: Option<Value>) -> Result<Option<OrderedMap<String, Value>>, Invalid> {
    match payload {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(map)) => Ok(Some(map)),
        Some(_) => Err(invalid(
            "Message 'payload' property must be an object or null",
        )),
    }
}

/// `id: string`, non-empty.
fn operation_id(id: Option<Value>) -> Result<String, Invalid> {
    match id {
        Some(Value::String(id)) if !id.is_empty() => Ok(id),
        Some(Value::String(_)) => Err(invalid("Message 'id' property must not be empty")),
        _ => Err(invalid("Message 'id' property must be a string")),
    }
}

/// `payload: { query?: string; documentId?: string | null; operationName?: string | null;
/// variables?: Record | null; extensions?: Record | null }`.
fn subscribe_payload(payload: Option<Value>) -> Result<Params, Invalid> {
    let Some(Value::Object(payload)) = payload else {
        return Err(invalid(
            "Subscribe message 'payload' property must be an object",
        ));
    };
    let mut params = Params::default();
    let mut query = None;
    for (key, value) in payload {
        match key.as_str() {
            "query" => match value {
                Value::String(q) => query = Some(q),
                Value::Null => query = None,
                _ => {
                    return Err(invalid(
                        "Subscribe message payload 'query' property must be a string",
                    ));
                }
            },
            "documentId" => {
                params.document_id = match value {
                    Value::String(id) => (!id.is_empty()).then_some(id),
                    Value::Null => None,
                    _ => {
                        return Err(invalid(
                            "Subscribe message payload 'documentId' property must be a string or null",
                        ));
                    }
                };
            }
            "operationName" => {
                params.operation_name = match value {
                    Value::String(name) => Some(name),
                    Value::Null => None,
                    _ => {
                        return Err(invalid(
                            "Subscribe message payload 'operationName' property must be a string or null",
                        ));
                    }
                };
            }
            "variables" => params.variables = record_or_null(value, "variables")?,
            "extensions" => params.extensions = record_or_null(value, "extensions")?,
            _ => {}
        }
    }
    if let Some(q) = query {
        params.query = q;
    } else if !has_persisted_identifier(params.document_id.as_deref(), &params.extensions) {
        return Err(invalid(
            "Subscribe message payload 'query' property must be a string",
        ));
    }
    Ok(params)
}

fn record_or_null(value: Value, name: &str) -> Result<OrderedMap<String, Value>, Invalid> {
    match value {
        Value::Object(map) => Ok(map),
        Value::Null => Ok(OrderedMap::new()),
        _ => Err(invalid(format!(
            "Subscribe message payload '{name}' property must be an object or null"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Encoding.

const NEXT_SUFFIX: &str = r#"next","payload":"#;

fn with_payload(kind: &str, payload: &OrderedMap<String, Value>) -> Utf8Bytes {
    let mut out = String::with_capacity(32);
    out.push_str(r#"{"type":""#);
    out.push_str(kind);
    out.push_str(r#"","payload":{"#);
    for (i, (key, value)) in payload.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_str(&mut out, key);
        out.push(':');
        value.write_json(&mut out);
    }
    out.push_str("}}");
    Utf8Bytes::from(out)
}

/// `{"type":"connection_ack"[,"payload":{…}]}`.
pub(crate) fn connection_ack(payload: Option<&OrderedMap<String, Value>>) -> Utf8Bytes {
    match payload {
        None => Utf8Bytes::from_static(r#"{"type":"connection_ack"}"#),
        Some(payload) => with_payload("connection_ack", payload),
    }
}

/// A `ping` without payload: the keep-alive.
pub(crate) const PING: &str = r#"{"type":"ping"}"#;

/// Keep-alive `ping` as static [`Utf8Bytes`] (zero allocations).
pub(crate) const fn ping() -> Utf8Bytes {
    Utf8Bytes::from_static(PING)
}

/// `{"type":"pong"[,"payload":{…}]}`.
pub(crate) fn pong(payload: Option<&OrderedMap<String, Value>>) -> Utf8Bytes {
    match payload {
        None => Utf8Bytes::from_static(r#"{"type":"pong"}"#),
        Some(payload) => with_payload("pong", payload),
    }
}

/// Append `s` as a JSON string.
fn write_str(out: &mut String, s: &str) {
    // `Value::write_json` owns the escaping rules; strings without
    // characters to escape (ids are usually short and plain) are copied.
    let needs_escape = s.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20);
    if needs_escape {
        Value::String(s.to_owned()).write_json(out);
    } else {
        out.push('"');
        out.push_str(s);
        out.push('"');
    }
}

/// The frames of one operation, sharing the encoded id: built once when
/// the operation starts, and written into a connection-owned reusable
/// `BytesMut` slab so streamed frames allocate zero buffers.
///
/// Also owns the operation's id without a second heap allocation: for
/// unescaped ids (the common case), `id()` slices straight out of
/// `{"id":"<id>","type":"next","payload":`; for ids that needed JSON
/// escaping, the raw id is appended right after `next_head` in the same
/// allocation.
#[derive(Debug, Clone)]
pub(crate) struct OperationFrames {
    buf: Box<str>,
    /// Byte length of the `next_head` prefix inside `buf`. Equal to
    /// `buf.len()` when the id required no JSON escaping.
    next_head_len: u32,
}

impl OperationFrames {
    pub(crate) fn new(id: &str) -> Self {
        const PREFIX: &str = r#"{"id":""#; // 7 bytes
        const MID: &str = r#"","type":""#; // 10 bytes
        let needs_escape = id.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20);
        if needs_escape {
            let mut head = String::with_capacity(id.len() * 2 + 18 + NEXT_SUFFIX.len() + id.len());
            head.push_str(r#"{"id":"#);
            Value::String(id.to_owned()).write_json(&mut head);
            head.push_str(r#","type":""#);
            head.push_str(NEXT_SUFFIX);
            let next_head_len = u32::try_from(head.len()).expect("operation id fits in u32");
            head.push_str(id);
            Self {
                buf: head.into_boxed_str(),
                next_head_len,
            }
        } else {
            let total = PREFIX.len() + id.len() + MID.len() + NEXT_SUFFIX.len();
            let mut head = String::with_capacity(total);
            head.push_str(PREFIX);
            head.push_str(id);
            head.push_str(MID);
            head.push_str(NEXT_SUFFIX);
            debug_assert_eq!(head.len(), head.capacity());
            let next_head_len = u32::try_from(head.len()).expect("operation id fits in u32");
            Self {
                buf: head.into_boxed_str(),
                next_head_len,
            }
        }
    }

    /// The operation's unescaped id.
    #[inline]
    pub(crate) fn id(&self) -> &str {
        let head_len = self.next_head_len as usize;
        if head_len == self.buf.len() {
            // `{"id":"<id>","type":"next","payload":`
            &self.buf[7..head_len - 10 - NEXT_SUFFIX.len()]
        } else {
            &self.buf[head_len..]
        }
    }

    #[inline]
    fn next_head(&self) -> &[u8] {
        &self.buf.as_bytes()[..self.next_head_len as usize]
    }

    #[inline]
    fn type_head(&self) -> &[u8] {
        &self.buf.as_bytes()[..self.next_head_len as usize - NEXT_SUFFIX.len()]
    }

    /// `{"id":…,"type":"next","payload":<response>}` written into `frame_buf`.
    /// `frame_buf` records a bounded size hint so subsequent frames skip
    /// walking the response tree with `json_size_hint`, and cleans up on
    /// panic unwind via [`crate::frame_buf::FrameBuf`].
    pub(crate) fn next_into(&self, response: &Response, frame_buf: &mut FrameBuf) -> Utf8Bytes {
        let head = self.next_head();
        let bytes = frame_buf.write_frame(
            ReservePolicy::WsAmortized,
            true,
            |hint| {
                if hint == 0 {
                    head.len() + 1 + response.json_size_hint()
                } else {
                    hint as usize
                }
            },
            |buf| {
                buf.extend_from_slice(head);
                response.write_json_bytes(|chunk| buf.extend_from_slice(chunk));
                buf.extend_from_slice(b"}");
            },
        );
        Utf8Bytes::try_from(bytes).expect("JSON frame is valid UTF-8")
    }

    /// `{"id":…,"type":"error","payload":[<GraphQLError>…]}` (PROTOCOL.md
    /// "Error": the payload is a list of GraphQL errors).
    pub(crate) fn error(&self, errors: &[GraphQLError]) -> Utf8Bytes {
        let head = self.type_head();
        let mut out = String::with_capacity(head.len() + 24 + errors.len() * 64);
        out.push_str(std::str::from_utf8(head).expect("valid UTF-8 prefix"));
        out.push_str(r#"error","payload":["#);
        for (i, error) in errors.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            error.to_value().write_json(&mut out);
        }
        out.push_str("]}");
        Utf8Bytes::from(out)
    }

    /// `{"id":…,"type":"complete"}` written into `frame_buf`.
    pub(crate) fn complete_into(&self, frame_buf: &mut FrameBuf) -> Utf8Bytes {
        let head = self.type_head();
        let needed = head.len() + 10;
        let bytes = frame_buf.write_frame(
            ReservePolicy::WsAmortized,
            false,
            |_| needed,
            |buf| {
                buf.extend_from_slice(head);
                buf.extend_from_slice(br#"complete"}"#);
            },
        );
        Utf8Bytes::try_from(bytes).expect("JSON frame is valid UTF-8")
    }
}

#[cfg(test)]
mod tests {
    use artemis_core::{GraphQLError, Value};
    use artemis_server::Response;

    use super::OperationFrames;
    use crate::frame_buf::{FRAME_SLAB_MAX_RETAIN, FrameBuf};

    #[test]
    fn operation_frames_roundtrips_plain_and_escaped_ids() {
        for id in ["1", "op-42", r#"a"b\c"#, "line\nbreak", "\x00ctrl", "café"] {
            let frames = OperationFrames::new(id);
            assert_eq!(frames.id(), id, "id mismatch for {id:?}");
            let mut frame_buf = FrameBuf::new();

            let resp = Response::new(
                Some(Value::object([("ok", Value::Boolean(true))])),
                Vec::new(),
            );
            let next = frames.next_into(&resp, &mut frame_buf);
            let encoded_id = Value::String(id.to_owned()).to_json_string();
            assert_eq!(
                next.as_str(),
                format!(
                    r#"{{"id":{encoded_id},"type":"next","payload":{{"data":{{"ok":true}}}}}}"#
                )
            );

            let complete = frames.complete_into(&mut frame_buf);
            assert_eq!(
                complete.as_str(),
                format!(r#"{{"id":{encoded_id},"type":"complete"}}"#)
            );

            let err = frames.error(&[GraphQLError::new("boom")]);
            assert_eq!(
                err.as_str(),
                format!(r#"{{"id":{encoded_id},"type":"error","payload":[{{"message":"boom"}}]}}"#)
            );
        }
    }

    #[test]
    fn oversized_frame_does_not_pin_unbounded_hint_or_slab() {
        let frames = OperationFrames::new("big");
        let mut frame_buf = FrameBuf::new();

        let big = Response::new(
            Some(Value::object([(
                "blob",
                Value::from("x".repeat(FRAME_SLAB_MAX_RETAIN + 16_384)),
            )])),
            Vec::new(),
        );
        let big_frame = frames.next_into(&big, &mut frame_buf);
        assert!(big_frame.len() > FRAME_SLAB_MAX_RETAIN);
        assert!(
            (frame_buf.hint() as usize) <= FRAME_SLAB_MAX_RETAIN,
            "frame_hint {} exceeded retention cap {FRAME_SLAB_MAX_RETAIN}",
            frame_buf.hint()
        );
        assert!(
            (frame_buf.slab_cap() as usize) <= FRAME_SLAB_MAX_RETAIN,
            "slab_cap {} exceeded retention cap {FRAME_SLAB_MAX_RETAIN}",
            frame_buf.slab_cap()
        );
        assert!(
            frame_buf.capacity() <= FRAME_SLAB_MAX_RETAIN,
            "retained buf capacity {} exceeded retention cap {FRAME_SLAB_MAX_RETAIN}",
            frame_buf.capacity()
        );
    }

    #[test]
    fn fast_subscribe_repeated_keys_match_general_semantics() {
        use super::{ClientMessage, decode};

        // Later valid value clears an earlier type error on the same key.
        let ok =
            decode(br#"{"id":"1","type":"subscribe","payload":{"query":123,"query":"{ hello }"}}"#)
                .expect("later valid query succeeds");
        match ok {
            ClientMessage::Subscribe { id, params } => {
                assert_eq!(id, "1");
                assert_eq!(params.query, "{ hello }");
            }
            other => panic!("unexpected {other:?}"),
        }

        // Later type error on an earlier key reports in first-appearance order.
        let err = decode(
            br#"{"id":"1","type":"subscribe","payload":{"query":"{ a }","variables":123,"query":456}}"#,
        )
        .unwrap_err();
        assert_eq!(
            err.0,
            "Subscribe message payload 'query' property must be a string"
        );

        // Null clears a previous valid query.
        let err =
            decode(br#"{"id":"1","type":"subscribe","payload":{"query":"{ a }","query":null}}"#)
                .unwrap_err();
        assert_eq!(
            err.0,
            "Subscribe message payload 'query' property must be a string"
        );
    }
}
