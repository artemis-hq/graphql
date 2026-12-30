//! The `graphql-transport-ws` protocol checker inside the in-memory
//! socket (spec/WsClient.tla, `chk`).
//!
//! The socket sees every client message when the server *reads* it and
//! every frame when the server *writes* it, in the order the connection
//! task did both, so the checker knows exactly what the server had handled
//! when it wrote each frame. It tracks two explicit machines:
//!
//! - the connection, [`Conn`], moved by [`conn_read`] and [`conn_write`];
//! - each operation id, [`Op`] plus a count of refusals that may still be
//!   owed, moved by [`op_event`].
//!
//! The checker knows the protocol, not the server's configuration: it does
//! not know `max_operations`, so a `subscribe` read while an earlier one
//! for the same id is unanswered may have been refused (`error` owed) or
//! be a duplicate (4409); it accepts either. Frames the server may write
//! are exactly those of `WsConnection.tla` (checked by `WsClient.tla`,
//! with the control queue and operation frames it abstracts).

use std::collections::{HashMap, VecDeque};

use artemis_core::json::{TopLevel, parse_object_members};
use artemis_core::{OrderedMap, Value};
use axum::extract::ws::Message;

/// How far initialisation got before a message that requires the connection
/// to close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpectingPhase {
    /// `connection_init` was never read.
    BeforeInit,
    /// `connection_init` was read, `connection_ack` not written yet.
    InitRead,
    /// `connection_ack` was already written.
    Acked,
}

/// The connection, as far as the server's frames are concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Conn {
    /// `connection_init` not read yet.
    AwaitingInit,
    /// `connection_init` read, `connection_ack` not written yet.
    Initialising,
    /// `connection_ack` written.
    Ready,
    /// A message was read that requires the connection to close with `code`
    /// (4401, 4409, 4429).
    Expecting { code: u16, phase: ExpectingPhase },
    /// The server wrote its close frame.
    Closed,
    /// The server read the client's close frame (the socket answers it).
    PeerClosed,
}

/// A client message, as the server decodes it (artemis-axum
/// `ws::message::decode_general`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClientMsg {
    Init,
    Subscribe(String),
    Complete(String),
    CloseFrame,
    /// `ping`, `pong`, a WebSocket ping or pong, or a message the server
    /// closes with 4400.
    Other,
}

/// What a client message does to the connection. `streaming`: the
/// subscribed id has an operation known to be running (it wrote `next`).
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn conn_read(conn: Conn, msg: &ClientMsg, streaming: bool) -> Conn {
    match conn {
        Conn::Closed => match msg {
            ClientMsg::Init
            | ClientMsg::Subscribe(_)
            | ClientMsg::Complete(_)
            | ClientMsg::CloseFrame
            | ClientMsg::Other => Conn::Closed,
        },
        Conn::PeerClosed => match msg {
            ClientMsg::Init
            | ClientMsg::Subscribe(_)
            | ClientMsg::Complete(_)
            | ClientMsg::CloseFrame
            | ClientMsg::Other => Conn::PeerClosed,
        },
        Conn::AwaitingInit => match msg {
            ClientMsg::CloseFrame => Conn::PeerClosed,
            ClientMsg::Init => Conn::Initialising,
            ClientMsg::Subscribe(_) => Conn::Expecting {
                code: 4401,
                phase: ExpectingPhase::BeforeInit,
            },
            ClientMsg::Complete(_) | ClientMsg::Other => Conn::AwaitingInit,
        },
        Conn::Initialising => match msg {
            ClientMsg::CloseFrame => Conn::PeerClosed,
            ClientMsg::Init => Conn::Expecting {
                code: 4429,
                phase: ExpectingPhase::InitRead,
            },
            // A subscribe while the hook runs is 4401 or, when the hook has
            // just accepted (the ack queued, not written), registered: either.
            ClientMsg::Subscribe(_) | ClientMsg::Complete(_) | ClientMsg::Other => {
                Conn::Initialising
            }
        },
        Conn::Ready => match msg {
            ClientMsg::CloseFrame => Conn::PeerClosed,
            ClientMsg::Init => Conn::Expecting {
                code: 4429,
                phase: ExpectingPhase::Acked,
            },
            ClientMsg::Subscribe(_) if streaming => Conn::Expecting {
                code: 4409,
                phase: ExpectingPhase::Acked,
            },
            ClientMsg::Subscribe(_) | ClientMsg::Complete(_) | ClientMsg::Other => Conn::Ready,
        },
        Conn::Expecting { code, phase } => match msg {
            ClientMsg::CloseFrame => Conn::PeerClosed,
            ClientMsg::Init
            | ClientMsg::Subscribe(_)
            | ClientMsg::Complete(_)
            | ClientMsg::Other => Conn::Expecting { code, phase },
        },
    }
}

/// A frame the server wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServerFrame {
    Ack,
    /// `ping` / `pong`, or a WebSocket ping or pong.
    Control,
    Next(String),
    Complete(String),
    Error(String),
    Close(u16),
    /// Not a `graphql-transport-ws` server message.
    Unknown,
}

/// Which operation frame (for [`conn_write`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Write {
    Ack,
    Control,
    /// `next` or `complete`.
    OpFrame,
    Error,
    Close(u16),
    Unknown,
}

/// What a frame does to the connection, or why the server may not write it.
#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::match_same_arms)] // one row per protocol rule
pub(crate) fn conn_write(conn: Conn, write: Write) -> Result<Conn, String> {
    match conn {
        Conn::Closed => match write {
            Write::Ack
            | Write::Control
            | Write::OpFrame
            | Write::Error
            | Write::Close(_)
            | Write::Unknown => Err("a frame after the server's close frame".to_owned()),
        },
        Conn::PeerClosed => match write {
            Write::Ack
            | Write::Control
            | Write::OpFrame
            | Write::Error
            | Write::Close(_)
            | Write::Unknown => {
                Err("a frame after the server read the client's close frame".to_owned())
            }
        },
        Conn::AwaitingInit => match write {
            Write::Unknown => Err("not a graphql-transport-ws server message".to_owned()),
            Write::Control => Ok(Conn::AwaitingInit),
            Write::Ack => Err("connection_ack before connection_init was read".to_owned()),
            Write::OpFrame | Write::Error => {
                Err("an operation frame before connection_ack".to_owned())
            }
            Write::Close(_) => Ok(Conn::Closed),
        },
        Conn::Initialising => match write {
            Write::Unknown => Err("not a graphql-transport-ws server message".to_owned()),
            Write::Control => Ok(Conn::Initialising),
            Write::Ack => Ok(Conn::Ready),
            Write::OpFrame | Write::Error => {
                Err("an operation frame before connection_ack".to_owned())
            }
            Write::Close(_) => Ok(Conn::Closed),
        },
        Conn::Ready => match write {
            Write::Unknown => Err("not a graphql-transport-ws server message".to_owned()),
            Write::Control | Write::OpFrame | Write::Error => Ok(Conn::Ready),
            Write::Ack => Err("a second connection_ack".to_owned()),
            Write::Close(_) => Ok(Conn::Closed),
        },
        Conn::Expecting { code, phase } => match write {
            Write::Unknown => Err("not a graphql-transport-ws server message".to_owned()),
            Write::Control => Ok(Conn::Expecting { code, phase }),
            Write::Ack => match phase {
                ExpectingPhase::BeforeInit => {
                    Err("connection_ack before connection_init was read".to_owned())
                }
                ExpectingPhase::InitRead => Ok(Conn::Expecting {
                    code,
                    phase: ExpectingPhase::Acked,
                }),
                ExpectingPhase::Acked => Err("a second connection_ack".to_owned()),
            },
            Write::OpFrame => Err(format!(
                "an operation frame after a message that closes the connection with {code}"
            )),
            Write::Error => match phase {
                ExpectingPhase::BeforeInit | ExpectingPhase::InitRead => {
                    Err("an operation frame before connection_ack".to_owned())
                }
                // Only refusals (control replies) may still go out; `op_event`
                // checks it is one.
                ExpectingPhase::Acked => Ok(Conn::Expecting { code, phase }),
            },
            Write::Close(c) => {
                if c != code && c != 1009 {
                    Err(format!(
                        "closed with {c}, where the client's message requires {code}"
                    ))
                } else {
                    Ok(Conn::Closed)
                }
            }
        },
    }
}

/// One operation id. The model's `subs` / `framed`: `Requested` is one
/// unanswered `subscribe`, `Requested2` two (the first may have been
/// refused), `Streaming*` the same after a `next` (so the server
/// registered it).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Op {
    #[default]
    Idle,
    Requested,
    Requested2,
    Streaming,
    Streaming2,
}

/// What happens to an operation id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpEvent {
    /// A `subscribe` the server registers or refuses (not a 4401 / 4409).
    Subscribe,
    /// The client's `complete`, read.
    Cancel,
    Next,
    Complete,
    /// `error`; `closing`: a message requiring a close was read (only a
    /// refusal may still be written).
    Error {
        closing: bool,
    },
}

/// Refusals (`error`) that may still come for subscribes the client
/// cancelled before they were answered, at most 2.
pub(crate) type Owed = u8;

/// The only place an operation id's state changes.
///
/// Refusals are control frames, queued when the `subscribe` is read and
/// written in order before any operation frame (`Connection::poll_write`).
/// So an owed refusal comes before any `error` for a later `subscribe` of
/// the same id, and once a `next` or `complete` for the id is written
/// every owed refusal has been written (or never will be).
#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::match_same_arms)] // one row per protocol rule
pub(crate) fn op_event(op: Op, owed: Owed, event: OpEvent) -> Result<(Op, Owed), &'static str> {
    use Op::{Idle, Requested, Requested2, Streaming, Streaming2};
    match op {
        Idle => match event {
            OpEvent::Subscribe => Ok((Requested, owed)),
            OpEvent::Cancel => Ok((Idle, owed)),
            OpEvent::Next => Err("`next` for an operation that is not running"),
            OpEvent::Complete => Err("`complete` for an operation that is not running"),
            OpEvent::Error { .. } => {
                if owed > 0 {
                    Ok((Idle, owed - 1))
                } else {
                    Err("`error` for an operation that is not running")
                }
            }
        },
        Requested => match event {
            OpEvent::Subscribe => Ok((Requested2, owed)),
            OpEvent::Cancel => Ok((Idle, (owed + 1).min(2))),
            OpEvent::Next => Ok((Streaming, 0)),
            OpEvent::Complete => Ok((Idle, 0)),
            OpEvent::Error { .. } => {
                if owed > 0 {
                    Ok((Requested, owed - 1))
                } else {
                    Ok((Idle, 0))
                }
            }
        },
        Requested2 => match event {
            OpEvent::Subscribe => Ok((Requested2, owed)),
            OpEvent::Cancel => Ok((Idle, 2)),
            OpEvent::Next => Ok((Streaming2, 0)),
            OpEvent::Complete => Ok((Requested, 0)),
            OpEvent::Error { .. } => {
                if owed > 0 {
                    Ok((Requested2, owed - 1))
                } else {
                    Ok((Requested, 0))
                }
            }
        },
        Streaming => match event {
            // A known-running id is a 4409 (`conn_read`), not a subscription.
            OpEvent::Subscribe => Ok((Streaming, owed)),
            OpEvent::Cancel => Ok((Idle, owed)),
            OpEvent::Next => Ok((Streaming, 0)),
            OpEvent::Complete => Ok((Idle, 0)),
            OpEvent::Error { closing } => {
                if owed > 0 {
                    Ok((Streaming, owed - 1))
                } else if closing {
                    Err(
                        "`error` for a running operation after a message that closes the connection",
                    )
                } else {
                    Ok((Idle, 0))
                }
            }
        },
        Streaming2 => match event {
            OpEvent::Subscribe => Ok((Streaming2, owed)),
            OpEvent::Cancel => Ok((Idle, owed)),
            OpEvent::Next => Ok((Streaming2, 0)),
            OpEvent::Complete => Ok((Streaming, 0)),
            OpEvent::Error { closing } => {
                if owed > 0 {
                    Ok((Streaming2, owed - 1))
                } else if closing {
                    Err(
                        "`error` for a running operation after a message that closes the connection",
                    )
                } else {
                    Ok((Streaming, 0))
                }
            }
        },
    }
}

/// The checker: the connection, every operation id, and the first
/// violation.
#[derive(Debug)]
pub(crate) struct Checker {
    conn: Conn,
    ops: HashMap<String, (Op, u8)>,
    /// The last events (`true` = server wrote, `false` = server read), kept as
    /// raw messages and formatted only if a violation is reported.
    transcript: VecDeque<(bool, Message)>,
}

impl Default for Checker {
    fn default() -> Self {
        Self {
            conn: Conn::AwaitingInit,
            ops: HashMap::new(),
            transcript: VecDeque::with_capacity(TRANSCRIPT),
        }
    }
}

const TRANSCRIPT: usize = 16;

impl Checker {
    fn log(&mut self, wrote: bool, message: &Message) {
        if self.transcript.len() == TRANSCRIPT {
            self.transcript.pop_front();
        }
        self.transcript.push_back((wrote, message.clone()));
    }

    /// The transcript, one event per line.
    pub(crate) fn transcript(&self) -> String {
        self.transcript
            .iter()
            .fold(String::new(), |mut out, (wrote, m)| {
                out.push_str(if *wrote {
                    "  server wrote  "
                } else {
                    "  server read   "
                });
                out.push_str(&show(m));
                out.push('\n');
                out
            })
    }

    /// The server read `message`.
    pub(crate) fn read(&mut self, message: &Message) {
        let msg = classify_client(message);
        self.log(false, message);
        let streaming = match &msg {
            ClientMsg::Subscribe(id) => matches!(
                self.ops.get(id.as_str()),
                Some((Op::Streaming | Op::Streaming2, _))
            ),
            ClientMsg::Init | ClientMsg::Complete(_) | ClientMsg::CloseFrame | ClientMsg::Other => {
                false
            }
        };
        let before = self.conn;
        self.conn = conn_read(before, &msg, streaming);
        let registers = matches!(before, Conn::Initialising | Conn::Ready) && self.conn == before;
        match msg {
            ClientMsg::Subscribe(id) if registers => self.op(&id, OpEvent::Subscribe).ok(),
            ClientMsg::Complete(id) if !matches!(before, Conn::Closed | Conn::PeerClosed) => {
                self.op(&id, OpEvent::Cancel).ok()
            }
            ClientMsg::Init
            | ClientMsg::Subscribe(_)
            | ClientMsg::Complete(_)
            | ClientMsg::CloseFrame
            | ClientMsg::Other => None,
        };
    }

    fn op(&mut self, id: &str, event: OpEvent) -> Result<(), String> {
        if let Some(slot) = self.ops.get_mut(id) {
            *slot = op_event(slot.0, slot.1, event).map_err(|e| format!("{e} ({id:?})"))?;
        } else {
            let next = op_event(Op::Idle, 0, event).map_err(|e| format!("{e} ({id:?})"))?;
            self.ops.insert(id.to_owned(), next);
        }
        Ok(())
    }

    /// The server wrote `message`: `Err` with the violation.
    pub(crate) fn write(&mut self, message: &Message) -> Result<(), String> {
        self.log(true, message);
        let frame = classify_server(message);
        let write = match &frame {
            ServerFrame::Ack => Write::Ack,
            ServerFrame::Control => Write::Control,
            ServerFrame::Next(_) | ServerFrame::Complete(_) => Write::OpFrame,
            ServerFrame::Error(_) => Write::Error,
            ServerFrame::Close(c) => Write::Close(*c),
            ServerFrame::Unknown => Write::Unknown,
        };
        let closing = matches!(self.conn, Conn::Expecting { .. });
        self.conn = conn_write(self.conn, write)?;
        match frame {
            ServerFrame::Next(id) => self.op(&id, OpEvent::Next),
            ServerFrame::Complete(id) => self.op(&id, OpEvent::Complete),
            ServerFrame::Error(id) => self.op(&id, OpEvent::Error { closing }),
            ServerFrame::Ack
            | ServerFrame::Control
            | ServerFrame::Close(_)
            | ServerFrame::Unknown => Ok(()),
        }
    }

    /// Whether the server has read the client's close frame and not
    /// written its own (the socket then answers it).
    pub(crate) fn answers_peer_close(&self) -> bool {
        self.conn == Conn::PeerClosed
    }
}

fn show(message: &Message) -> String {
    match message {
        Message::Text(t) => t.as_str().to_owned(),
        Message::Close(Some(f)) => format!("close {} {}", f.code, f.reason.as_str()),
        Message::Close(None) => "close".to_owned(),
        other => format!("{other:?}"),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PayloadShape {
    Absent,
    Null,
    ValidSubscribe,
    OtherObject,
    Invalid,
}

fn is_valid_subscribe_payload(map: &OrderedMap<String, Value>) -> bool {
    let query_ok = matches!(map.get("query"), Some(Value::String(_)));
    let op_name_ok = matches!(
        map.get("operationName"),
        None | Some(Value::String(_) | Value::Null)
    );
    let vars_ok = matches!(
        map.get("variables"),
        None | Some(Value::Object(_) | Value::Null)
    );
    let ext_ok = matches!(
        map.get("extensions"),
        None | Some(Value::Object(_) | Value::Null)
    );
    query_ok && op_name_ok && vars_ok && ext_ok
}

/// The server's decoding of a client message (`decode_general`): an
/// invalid message is `Other` (the server closes with 4400).
pub(crate) fn classify_client(message: &Message) -> ClientMsg {
    let bytes = match message {
        Message::Close(_) => return ClientMsg::CloseFrame,
        Message::Text(t) => t.as_bytes(),
        Message::Binary(b) => b.as_ref(),
        Message::Ping(_) | Message::Pong(_) => return ClientMsg::Other,
    };
    let mut kind: Option<String> = None;
    let mut id: Option<String> = None;
    let mut payload = PayloadShape::Absent;
    let parsed = parse_object_members(bytes, |key, value| match key {
        "type" => {
            kind = match value {
                Value::String(s) => Some(s),
                _ => None,
            };
        }
        "id" => {
            id = match value {
                Value::String(s) if !s.is_empty() => Some(s),
                _ => None,
            };
        }
        "payload" => {
            payload = match value {
                Value::Null => PayloadShape::Null,
                Value::Object(map) if is_valid_subscribe_payload(&map) => {
                    PayloadShape::ValidSubscribe
                }
                Value::Object(_) => PayloadShape::OtherObject,
                _ => PayloadShape::Invalid,
            };
        }
        _ => {}
    });
    if !matches!(parsed, Ok(TopLevel::Object)) {
        return ClientMsg::Other;
    }
    match kind.as_deref() {
        Some("connection_init")
            if matches!(
                payload,
                PayloadShape::Absent
                    | PayloadShape::Null
                    | PayloadShape::ValidSubscribe
                    | PayloadShape::OtherObject
            ) =>
        {
            ClientMsg::Init
        }
        Some("subscribe") if payload == PayloadShape::ValidSubscribe => {
            id.map_or(ClientMsg::Other, ClientMsg::Subscribe)
        }
        Some("complete") => id.map_or(ClientMsg::Other, ClientMsg::Complete),
        _ => ClientMsg::Other,
    }
}

/// A frame the server wrote.
pub(crate) fn classify_server(message: &Message) -> ServerFrame {
    let bytes = match message {
        Message::Close(frame) => {
            return ServerFrame::Close(frame.as_ref().map_or(1005, |f| f.code));
        }
        Message::Ping(_) | Message::Pong(_) => return ServerFrame::Control,
        Message::Binary(_) => return ServerFrame::Unknown,
        Message::Text(t) => t.as_bytes(),
    };
    let mut kind: Option<String> = None;
    let mut id: Option<String> = None;
    let parsed = parse_object_members(bytes, |key, value| match key {
        "type" => {
            kind = match value {
                Value::String(s) => Some(s),
                _ => None,
            };
        }
        "id" => {
            id = match value {
                Value::String(s) => Some(s),
                _ => None,
            };
        }
        _ => {}
    });
    if !matches!(parsed, Ok(TopLevel::Object)) {
        return ServerFrame::Unknown;
    }
    match kind.as_deref() {
        Some("connection_ack") => ServerFrame::Ack,
        Some("ping" | "pong") => ServerFrame::Control,
        Some("next") => id.map_or(ServerFrame::Unknown, ServerFrame::Next),
        Some("complete") => id.map_or(ServerFrame::Unknown, ServerFrame::Complete),
        Some("error") => id.map_or(ServerFrame::Unknown, ServerFrame::Error),
        _ => ServerFrame::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(text: &str) -> ClientMsg {
        classify_client(&Message::Text(text.into()))
    }

    fn server(text: &str) -> ServerFrame {
        classify_server(&Message::Text(text.into()))
    }

    /// Text a JSON decoder must refuse as a whole: the server closes with 4400
    /// for each, so the checker must not see a `subscribe` in it.
    #[test]
    fn malformed_json_is_never_a_protocol_message() {
        let subscribe = |extra: &str| {
            format!(r#"{{"id":"1","type":"subscribe","payload":{{"query":"{{ a }}"}}{extra}}}"#)
        };
        assert_eq!(client(&subscribe("")), ClientMsg::Subscribe("1".to_owned()));
        for extra in [
            ",",                      // trailing comma
            r#","x""#,                // key without a value
            r#","x":01"#,             // leading zero
            r#","x":1."#,             // no fraction digits
            r#","x":1e"#,             // no exponent digits
            r#","x":1e999"#,          // not a finite number
            r#","x":-"#,              // sign only
            r#","x":tru"#,            // cut literal
            r#","x":[1,]"#,           // trailing comma in a list
            r#","x":"\q""#,           // unknown escape
            r#","x":"\u12g4""#,       // bad hex digit
            r#","x":"\ud800""#,       // lone high surrogate
            r#","x":"\udc00""#,       // lone low surrogate
            r#","x":"\ud800\u0041""#, // high surrogate without a low one
            ",\"x\":\"\n\"",          // raw control character
        ] {
            let text = subscribe(extra);
            assert_eq!(client(&text), ClientMsg::Other, "{text}");
            let frame = text.replace("subscribe", "next");
            assert_eq!(server(&frame), ServerFrame::Unknown, "{frame}");
        }
        for text in ["", "[]", "1", "{", r#"{"type":"complete","id":"1"} x"#] {
            assert_eq!(client(text), ClientMsg::Other, "{text}");
            assert_eq!(server(text), ServerFrame::Unknown, "{text}");
        }
        assert_eq!(
            classify_client(&Message::Binary(vec![b'"', 0xff, b'"'].into())),
            ClientMsg::Other
        );
    }

    #[test]
    fn nesting_is_limited_like_the_server() {
        // The message object is one level itself.
        let nested = |n: usize| {
            format!(
                r#"{{"type":"complete","id":"1","x":{}{}}}"#,
                "[".repeat(n),
                "]".repeat(n)
            )
        };
        let max = artemis_core::json::DEFAULT_MAX_NESTING - 1;
        assert_eq!(client(&nested(max)), ClientMsg::Complete("1".to_owned()));
        assert_eq!(client(&nested(max + 1)), ClientMsg::Other);
    }

    #[test]
    fn escapes_whitespace_and_duplicate_keys_decode() {
        assert_eq!(
            client(" {\t\"type\" : \"comp\\u006cete\", \"\\u0069d\":\"\\ud83d\\ude00\\n\"}\r\n"),
            ClientMsg::Complete("\u{1f600}\n".to_owned())
        );
        // The last duplicate wins, also when it has the wrong type.
        assert_eq!(
            client(r#"{"id":"1","id":"2","type":"ping","type":"complete"}"#),
            ClientMsg::Complete("2".to_owned())
        );
        assert_eq!(
            client(r#"{"id":"1","id":2,"type":"complete"}"#),
            ClientMsg::Other
        );
        // Only the server may write an empty id.
        assert_eq!(client(r#"{"id":"","type":"complete"}"#), ClientMsg::Other);
        assert_eq!(
            server(r#"{"id":"","type":"complete"}"#),
            ServerFrame::Complete(String::new())
        );
    }

    #[test]
    fn payload_shapes_are_checked_like_the_server() {
        let subscribe = |payload: &str| {
            client(&format!(
                r#"{{"id":"1","type":"subscribe","payload":{payload}}}"#
            ))
        };
        for payload in [
            r#"{"query":"{ a }"}"#,
            r#"{"query":"{ a }","operationName":null,"variables":null,"extensions":null}"#,
            r#"{"query":"{ a }","operationName":"A","variables":{"x":1},"extensions":{}}"#,
        ] {
            assert_eq!(
                subscribe(payload),
                ClientMsg::Subscribe("1".to_owned()),
                "{payload}"
            );
        }
        for payload in [
            "null",
            "[]",
            "{}",
            r#"{"query":1}"#,
            r#"{"query":"{ a }","operationName":1}"#,
            r#"{"query":"{ a }","variables":[]}"#,
            r#"{"query":"{ a }","extensions":"x"}"#,
        ] {
            assert_eq!(subscribe(payload), ClientMsg::Other, "{payload}");
        }

        let init = |payload: &str| client(&format!(r#"{{"type":"connection_init"{payload}}}"#));
        for payload in ["", r#","payload":null"#, r#","payload":{"token":"t"}"#] {
            assert_eq!(init(payload), ClientMsg::Init, "{payload}");
        }
        for payload in [r#","payload":1"#, r#","payload":[]"#] {
            assert_eq!(init(payload), ClientMsg::Other, "{payload}");
        }
    }
}
