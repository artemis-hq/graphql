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

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};

use artemis_core::json::DEFAULT_MAX_NESTING;
use axum::extract::ws::Message;

/// Fast, deterministic word-at-a-time hasher for internal WS operation-id maps
/// (avoids `SipHash` overhead on short operation ids).
#[derive(Default)]
pub(crate) struct FastHasher(u64);

const FX_K: u64 = 0x517c_c1b7_2722_0a95;

impl FastHasher {
    #[inline]
    fn add_word(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(FX_K);
    }
}

impl Hasher for FastHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while let Some((chunk, rest)) = bytes.split_first_chunk::<8>() {
            self.add_word(u64::from_ne_bytes(*chunk));
            bytes = rest;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<4>() {
            self.add_word(u64::from(u32::from_ne_bytes(*chunk)));
            bytes = rest;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<2>() {
            self.add_word(u64::from(u16::from_ne_bytes(*chunk)));
            bytes = rest;
        }
        if let Some(&b) = bytes.first() {
            self.add_word(u64::from(b));
        }
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.add_word(u64::from(i));
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.add_word(i as u64);
    }
}

pub(crate) type FastHashMap<K, V> = HashMap<K, V, BuildHasherDefault<FastHasher>>;

/// The connection, as far as the server's frames are concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Conn {
    /// `connection_init` not read yet.
    AwaitingInit,
    /// `connection_init` read, `connection_ack` not written yet.
    Initialising,
    /// `connection_ack` written.
    Ready,
    /// A message was read that requires the connection to close with
    /// `code` (4401, 4409, 4429); `init_read` / `acked` as before it.
    Expecting {
        code: u16,
        init_read: bool,
        acked: bool,
    },
    /// The server wrote its close frame.
    Closed,
    /// The server read the client's close frame (the socket answers it).
    PeerClosed,
}

/// A client message, as the server decodes it (artemis-axum
/// `ws::message::decode_general`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClientMsg<'a> {
    Init,
    Subscribe(Cow<'a, str>),
    Complete(Cow<'a, str>),
    CloseFrame,
    /// `ping`, `pong`, a WebSocket ping or pong, or a message the server
    /// closes with 4400.
    Other,
}

/// What a client message does to the connection. `streaming`: the
/// subscribed id has an operation known to be running (it wrote `next`).
pub(crate) fn conn_read(conn: Conn, msg: &ClientMsg<'_>, streaming: bool) -> Conn {
    match (conn, msg) {
        (Conn::Closed, _) => Conn::Closed,
        (_, ClientMsg::CloseFrame) => Conn::PeerClosed,
        (Conn::AwaitingInit, ClientMsg::Init) => Conn::Initialising,
        (Conn::AwaitingInit, ClientMsg::Subscribe(_)) => Conn::Expecting {
            code: 4401,
            init_read: false,
            acked: false,
        },
        (Conn::Initialising, ClientMsg::Init) => Conn::Expecting {
            code: 4429,
            init_read: true,
            acked: false,
        },
        (Conn::Ready, ClientMsg::Init) => Conn::Expecting {
            code: 4429,
            init_read: true,
            acked: true,
        },
        (Conn::Ready, ClientMsg::Subscribe(_)) if streaming => Conn::Expecting {
            code: 4409,
            init_read: true,
            acked: true,
        },
        // A subscribe while the hook runs is 4401 or, when the hook has
        // just accepted (the ack queued, not written), registered: either.
        (Conn::Initialising | Conn::Ready, ClientMsg::Subscribe(_))
        | (_, ClientMsg::Complete(_) | ClientMsg::Other)
        | (Conn::Expecting { .. } | Conn::PeerClosed, _) => conn,
    }
}

/// A frame the server wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServerFrame<'a> {
    Ack,
    /// `ping` / `pong`, or a WebSocket ping or pong.
    Control,
    Next(Cow<'a, str>),
    Complete(Cow<'a, str>),
    Error(Cow<'a, str>),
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
#[allow(clippy::match_same_arms)] // one row per protocol rule
pub(crate) fn conn_write(conn: Conn, write: Write) -> Result<Conn, String> {
    match (conn, write) {
        (Conn::Closed, _) => Err("a frame after the server's close frame".to_owned()),
        (Conn::PeerClosed, _) => {
            Err("a frame after the server read the client's close frame".to_owned())
        }
        (_, Write::Unknown) => Err("not a graphql-transport-ws server message".to_owned()),
        (_, Write::Control) => Ok(conn),
        (Conn::AwaitingInit, Write::Ack) => {
            Err("connection_ack before connection_init was read".to_owned())
        }
        (Conn::Initialising, Write::Ack) => Ok(Conn::Ready),
        (Conn::Ready, Write::Ack) => Err("a second connection_ack".to_owned()),
        (
            Conn::Expecting {
                code,
                init_read,
                acked,
            },
            Write::Ack,
        ) => {
            if init_read && !acked {
                Ok(Conn::Expecting {
                    code,
                    init_read,
                    acked: true,
                })
            } else if acked {
                Err("a second connection_ack".to_owned())
            } else {
                Err("connection_ack before connection_init was read".to_owned())
            }
        }
        (Conn::Ready, Write::OpFrame | Write::Error) => Ok(conn),
        (Conn::AwaitingInit | Conn::Initialising, Write::OpFrame | Write::Error)
        | (Conn::Expecting { acked: false, .. }, Write::Error) => {
            Err("an operation frame before connection_ack".to_owned())
        }
        (Conn::Expecting { code, .. }, Write::OpFrame) => Err(format!(
            "an operation frame after a message that closes the connection with {code}"
        )),
        // Only refusals (control replies) may still go out; `op_event`
        // checks it is one.
        (Conn::Expecting { acked: true, .. }, Write::Error) => Ok(conn),
        (Conn::Expecting { code, .. }, Write::Close(c)) if c != code && c != 1009 => Err(format!(
            "closed with {c}, where the client's message requires {code}"
        )),
        (_, Write::Close(_)) => Ok(Conn::Closed),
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
#[allow(clippy::match_same_arms)] // one row per protocol rule
pub(crate) fn op_event(op: Op, owed: Owed, event: OpEvent) -> Result<(Op, Owed), &'static str> {
    use Op::{Idle, Requested, Requested2, Streaming, Streaming2};
    match (op, event) {
        (Idle, OpEvent::Subscribe) => Ok((Requested, owed)),
        (Requested | Requested2, OpEvent::Subscribe) => Ok((Requested2, owed)),
        // A known-running id is a 4409 (`conn_read`), not a subscription.
        (Streaming | Streaming2, OpEvent::Subscribe) => Ok((op, owed)),
        (Idle | Streaming | Streaming2, OpEvent::Cancel) => Ok((Idle, owed)),
        (Requested, OpEvent::Cancel) => Ok((Idle, (owed + 1).min(2))),
        (Requested2, OpEvent::Cancel) => Ok((Idle, 2)),
        (Idle, OpEvent::Next) => Err("`next` for an operation that is not running"),
        (Requested | Streaming, OpEvent::Next) => Ok((Streaming, 0)),
        (Requested2 | Streaming2, OpEvent::Next) => Ok((Streaming2, 0)),
        (Idle, OpEvent::Complete) => Err("`complete` for an operation that is not running"),
        (Requested | Streaming, OpEvent::Complete) => Ok((Idle, 0)),
        (Requested2, OpEvent::Complete) => Ok((Requested, 0)),
        (Streaming2, OpEvent::Complete) => Ok((Streaming, 0)),
        (_, OpEvent::Error { .. }) if owed > 0 => Ok((op, owed - 1)),
        (Requested, OpEvent::Error { .. }) | (Streaming, OpEvent::Error { closing: false }) => {
            Ok((Idle, 0))
        }
        (Requested2, OpEvent::Error { .. }) => Ok((Requested, 0)),
        (Streaming2, OpEvent::Error { closing: false }) => Ok((Streaming, 0)),
        (Idle, OpEvent::Error { .. }) => Err("`error` for an operation that is not running"),
        (Streaming | Streaming2, OpEvent::Error { closing: true }) => {
            Err("`error` for a running operation after a message that closes the connection")
        }
    }
}

/// The checker: the connection, every operation id, and the first
/// violation.
#[derive(Debug)]
pub(crate) struct Checker {
    conn: Conn,
    ops: FastHashMap<String, (Op, u8)>,
    /// The last events (`true` = server wrote, `false` = server read), kept as
    /// raw messages and formatted only if a violation is reported.
    transcript: VecDeque<(bool, Message)>,
}

impl Default for Checker {
    fn default() -> Self {
        Self {
            conn: Conn::AwaitingInit,
            ops: FastHashMap::default(),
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
                self.ops.get(id.as_ref()),
                Some((Op::Streaming | Op::Streaming2, _))
            ),
            _ => false,
        };
        let before = self.conn;
        self.conn = conn_read(before, &msg, streaming);
        let registers = matches!(before, Conn::Initialising | Conn::Ready) && self.conn == before;
        match msg {
            ClientMsg::Subscribe(id) if registers => self.op(&id, OpEvent::Subscribe).ok(),
            ClientMsg::Complete(id) if !matches!(before, Conn::Closed | Conn::PeerClosed) => {
                self.op(&id, OpEvent::Cancel).ok()
            }
            _ => None,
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
            _ => Ok(()),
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

/// Zero-allocation RFC 8259 JSON validator / top-level field scanner matching
/// `artemis_core::json::parse` so `classify_client` and `classify_server`
/// validate every message without allocating a `Value` tree for `payload`.
struct JsonScanner<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
    depth_left: usize,
}

impl<'a> JsonScanner<'a> {
    const fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            src,
            pos: 0,
            depth_left: DEFAULT_MAX_NESTING,
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    fn skip_ws(&mut self) {
        let bytes = self.bytes;
        let mut i = self.pos;
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n') {
            i += 1;
        }
        self.pos = i;
    }

    fn finish(&mut self) -> Result<(), ()> {
        self.skip_ws();
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(())
        }
    }

    #[inline]
    fn scan_string_end(&self, mut i: usize) -> usize {
        const LO: u64 = 0x0101_0101_0101_0101;
        const HI: u64 = 0x8080_8080_8080_8080;
        let bytes = self.bytes;
        while let Some(chunk) = bytes.get(i..i + 8) {
            let mut word = [0u8; 8];
            word.copy_from_slice(chunk);
            let w = u64::from_le_bytes(word);
            let ctrl = w.wrapping_sub(LO * 0x20) & !w;
            let q = w ^ (LO * u64::from(b'"'));
            let quote = q.wrapping_sub(LO) & !q;
            let bs = w ^ (LO * u64::from(b'\\'));
            let backslash = bs.wrapping_sub(LO) & !bs;
            let stops = (ctrl | quote | backslash) & HI;
            if stops != 0 {
                return i + (stops.trailing_zeros() / 8) as usize;
            }
            i += 8;
        }
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'"' || b == b'\\' || b < 0x20 {
                break;
            }
            i += 1;
        }
        i
    }

    #[inline]
    fn string_cow(&mut self) -> Result<Cow<'a, str>, ()> {
        if self.peek() != Some(b'"') {
            return Err(());
        }
        let start = self.pos + 1;
        let end = self.scan_string_end(start);
        match self.bytes.get(end) {
            Some(&b'"') => {
                self.pos = end + 1;
                Ok(Cow::Borrowed(&self.src[start..end]))
            }
            Some(&b'\\') => {
                self.pos = end;
                self.string_escaped(start)
            }
            _ => Err(()),
        }
    }

    #[cold]
    fn string_escaped(&mut self, start: usize) -> Result<Cow<'a, str>, ()> {
        let mut out = String::from(&self.src[start..self.pos]);
        while let Some(&b) = self.bytes.get(self.pos) {
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(Cow::Owned(out));
                }
                b'\\' => {
                    self.pos += 1;
                    let esc = *self.bytes.get(self.pos).ok_or(())?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let code = self.hex4()?;
                            if (0xD800..=0xDBFF).contains(&code) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(());
                                }
                                self.pos += 2;
                                let low = self.hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(());
                                }
                                let cp = 0x10000
                                    + (((u32::from(code) - 0xD800) << 10)
                                        | (u32::from(low) - 0xDC00));
                                out.push(char::from_u32(cp).ok_or(())?);
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err(());
                            } else {
                                out.push(char::from_u32(u32::from(code)).ok_or(())?);
                            }
                        }
                        _ => return Err(()),
                    }
                }
                0..=0x1F => return Err(()),
                _ => {
                    let seg_start = self.pos;
                    self.pos += 1;
                    while let Some(&c) = self.bytes.get(self.pos) {
                        if c == b'"' || c == b'\\' || c < 0x20 {
                            break;
                        }
                        self.pos += 1;
                    }
                    out.push_str(&self.src[seg_start..self.pos]);
                }
            }
        }
        Err(())
    }

    fn hex4(&mut self) -> Result<u16, ()> {
        let slice = self.bytes.get(self.pos..self.pos + 4).ok_or(())?;
        let mut val = 0u16;
        for &b in slice {
            let d = match b {
                b'0'..=b'9' => u16::from(b - b'0'),
                b'a'..=b'f' => u16::from(b - b'a' + 10),
                b'A'..=b'F' => u16::from(b - b'A' + 10),
                _ => return Err(()),
            };
            val = (val << 4) | d;
        }
        self.pos += 4;
        Ok(val)
    }

    #[inline]
    fn skip_string(&mut self) -> Result<(), ()> {
        if self.peek() != Some(b'"') {
            return Err(());
        }
        let mut i = self.scan_string_end(self.pos + 1);
        loop {
            match self.bytes.get(i) {
                Some(&b'"') => {
                    self.pos = i + 1;
                    return Ok(());
                }
                Some(&b'\\') => {
                    self.pos = i + 1;
                    let esc = *self.bytes.get(self.pos).ok_or(())?;
                    self.pos += 1;
                    match esc {
                        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                        b'u' => {
                            let code = self.hex4()?;
                            if (0xD800..=0xDBFF).contains(&code) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(());
                                }
                                self.pos += 2;
                                let low = self.hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(());
                                }
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err(());
                            }
                        }
                        _ => return Err(()),
                    }
                    i = self.scan_string_end(self.pos);
                }
                _ => return Err(()),
            }
        }
    }

    fn skip_number(&mut self) -> Result<(), ()> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(()),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        // `artemis_core::json` accepts a number that is an `i64` or a finite
        // double: every integer of up to 18 digits, anything else only if
        // it parses to a finite `f64` (an integer of 309 digits does not).
        let s = &self.src[start..self.pos];
        if (is_float || s.len() > 18) && !s.parse::<f64>().is_ok_and(f64::is_finite) {
            return Err(());
        }
        Ok(())
    }

    fn skip_value(&mut self) -> Result<(), ()> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => self.skip_string(),
            Some(b'{') => self.skip_object(),
            Some(b'[') => self.skip_array(),
            Some(b't') => self.expect_bytes(b"true"),
            Some(b'f') => self.expect_bytes(b"false"),
            Some(b'n') => self.expect_bytes(b"null"),
            Some(b'-' | b'0'..=b'9') => self.skip_number(),
            _ => Err(()),
        }
    }

    fn skip_object(&mut self) -> Result<(), ()> {
        if self.depth_left == 0 {
            return Err(());
        }
        self.depth_left -= 1;
        self.pos += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.depth_left += 1;
            return Ok(());
        }
        loop {
            self.skip_ws();
            self.skip_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(());
            }
            self.pos += 1;
            self.skip_value()?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    self.depth_left += 1;
                    return Ok(());
                }
                _ => return Err(()),
            }
        }
    }

    fn expect_bytes(&mut self, lit: &[u8]) -> Result<(), ()> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(())
        }
    }

    fn skip_array(&mut self) -> Result<(), ()> {
        if self.depth_left == 0 {
            return Err(());
        }
        self.depth_left -= 1;
        self.pos += 1;
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            self.depth_left += 1;
            return Ok(());
        }
        loop {
            self.skip_value()?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    self.depth_left += 1;
                    return Ok(());
                }
                _ => return Err(()),
            }
        }
    }

    fn object(
        &mut self,
        mut on_field: impl FnMut(Cow<'a, str>, &mut Self) -> Result<(), ()>,
    ) -> Result<(), ()> {
        if self.peek() != Some(b'{') || self.depth_left == 0 {
            return Err(());
        }
        self.depth_left -= 1;
        self.pos += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.depth_left += 1;
            return Ok(());
        }
        loop {
            self.skip_ws();
            let key = self.string_cow()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(());
            }
            self.pos += 1;
            self.skip_ws();
            on_field(key, self)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    self.depth_left += 1;
                    return Ok(());
                }
                _ => return Err(()),
            }
        }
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

fn scan_subscribe_payload(p: &mut JsonScanner<'_>) -> Result<bool, ()> {
    let mut has_query = false;
    let mut query_ok = true;
    let mut op_name_ok = true;
    let mut vars_ok = true;
    let mut ext_ok = true;
    p.object(|key, p| match key.as_ref() {
        "query" => {
            has_query = true;
            query_ok = p.peek() == Some(b'"');
            p.skip_value()
        }
        "operationName" => {
            op_name_ok = matches!(p.peek(), Some(b'"' | b'n'));
            p.skip_value()
        }
        "variables" => {
            vars_ok = matches!(p.peek(), Some(b'{' | b'n'));
            p.skip_value()
        }
        "extensions" => {
            ext_ok = matches!(p.peek(), Some(b'{' | b'n'));
            p.skip_value()
        }
        _ => p.skip_value(),
    })?;
    Ok(has_query && query_ok && op_name_ok && vars_ok && ext_ok)
}

/// The server's decoding of a client message (`decode_general`): an
/// invalid message is `Other` (the server closes with 4400).
pub(crate) fn classify_client(message: &Message) -> ClientMsg<'_> {
    let text = match message {
        Message::Close(_) => return ClientMsg::CloseFrame,
        Message::Text(t) => t.as_str(),
        Message::Binary(b) => match std::str::from_utf8(b) {
            Ok(s) => s,
            Err(_) => return ClientMsg::Other,
        },
        _ => return ClientMsg::Other,
    };
    let mut p = JsonScanner::new(text);
    p.skip_ws();
    let mut kind: Option<Cow<'_, str>> = None;
    let mut id: Option<Cow<'_, str>> = None;
    let mut payload = PayloadShape::Absent;
    let ok = p
        .object(|key, p| match key.as_ref() {
            "type" => {
                if p.peek() == Some(b'"') {
                    kind = Some(p.string_cow()?);
                    Ok(())
                } else {
                    kind = None;
                    p.skip_value()
                }
            }
            "id" => {
                if p.peek() == Some(b'"') {
                    let s = p.string_cow()?;
                    id = if s.is_empty() { None } else { Some(s) };
                    Ok(())
                } else {
                    id = None;
                    p.skip_value()
                }
            }
            "payload" => match p.peek() {
                Some(b'n') => {
                    payload = PayloadShape::Null;
                    p.skip_value()
                }
                Some(b'{') => {
                    payload = if scan_subscribe_payload(p)? {
                        PayloadShape::ValidSubscribe
                    } else {
                        PayloadShape::OtherObject
                    };
                    Ok(())
                }
                _ => {
                    payload = PayloadShape::Invalid;
                    p.skip_value()
                }
            },
            _ => p.skip_value(),
        })
        .and_then(|()| p.finish())
        .is_ok();
    if !ok {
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
pub(crate) fn classify_server(message: &Message) -> ServerFrame<'_> {
    let text = match message {
        Message::Close(frame) => {
            return ServerFrame::Close(frame.as_ref().map_or(1005, |f| f.code));
        }
        Message::Ping(_) | Message::Pong(_) => return ServerFrame::Control,
        Message::Binary(_) => return ServerFrame::Unknown,
        Message::Text(t) => t.as_str(),
    };
    let mut p = JsonScanner::new(text);
    p.skip_ws();
    let mut kind: Option<Cow<'_, str>> = None;
    let mut id: Option<Cow<'_, str>> = None;
    let ok = p
        .object(|key, p| match key.as_ref() {
            "type" => {
                if p.peek() == Some(b'"') {
                    kind = Some(p.string_cow()?);
                    Ok(())
                } else {
                    kind = None;
                    p.skip_value()
                }
            }
            "id" => {
                if p.peek() == Some(b'"') {
                    id = Some(p.string_cow()?);
                    Ok(())
                } else {
                    id = None;
                    p.skip_value()
                }
            }
            _ => p.skip_value(),
        })
        .and_then(|()| p.finish())
        .is_ok();
    if !ok {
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
