//! The explicit lifecycles of a `graphql-transport-ws` connection
//! ([`Phase`], [`Event`], [`transition`]) and of each operation on it
//! ([`OpStage`], [`OpEvent`], [`op_transition`]), in the style of the HTTP
//! request lifecycle (`src/lifecycle.rs`): the connection driver
//! (`connection.rs`) reports what it observed and these tables decide what
//! happens next. A pair outside a table is a bug in the driver.
//!
//! The tables are written down row by row in `spec/WsConnection.tla` and
//! pinned by the tests at the bottom of this file; change both together.
//! "PROTOCOL.md" is `graphql-ws`'s protocol document
//! (<https://github.com/enisdenjo/graphql-ws/blob/master/PROTOCOL.md>).

use super::close_code;

/// Why the server closes a connection: the close code (PROTOCOL.md, RFC
/// 6455 §7.4.1, and `graphql-ws`'s `CloseCode` enum) and its fixed reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseKind {
    /// `1001 Going Away`: graceful server shutdown.
    GoingAway,
    /// `1009 Message Too Big` (RFC 6455): a message over the size limit.
    MessageTooBig,
    /// `4400: <error-message>`: an invalid message (PROTOCOL.md "Invalid
    /// message"); the reason is the validation error.
    BadRequest,
    /// `4401 Unauthorized`: `subscribe` before `connection_ack`.
    Unauthorized,
    /// `4403 Forbidden`: the connection init hook rejected the connection.
    Forbidden,
    /// `4406 Subprotocol not acceptable`: the client did not offer
    /// `graphql-transport-ws` (`graphql-ws`'s `CloseCode`).
    SubprotocolNotAcceptable,
    /// `4408 Connection initialisation timeout`.
    ConnectionInitialisationTimeout,
    /// `4409 Subscriber for <id> already exists`.
    SubscriberAlreadyExists,
    /// `4429 Too many initialisation requests`.
    TooManyInitialisationRequests,
    /// `4500 Internal server error` (`graphql-ws`'s `CloseCode`): the
    /// connection init hook panicked.
    InternalServerError,
}

impl CloseKind {
    /// The close code.
    pub(crate) const fn code(self) -> u16 {
        match self {
            Self::GoingAway => close_code::GOING_AWAY,
            Self::MessageTooBig => close_code::MESSAGE_TOO_BIG,
            Self::BadRequest => close_code::BAD_REQUEST,
            Self::Unauthorized => close_code::UNAUTHORIZED,
            Self::Forbidden => close_code::FORBIDDEN,
            Self::SubprotocolNotAcceptable => close_code::SUBPROTOCOL_NOT_ACCEPTABLE,
            Self::ConnectionInitialisationTimeout => close_code::CONNECTION_INITIALISATION_TIMEOUT,
            Self::SubscriberAlreadyExists => close_code::SUBSCRIBER_ALREADY_EXISTS,
            Self::TooManyInitialisationRequests => close_code::TOO_MANY_INITIALISATION_REQUESTS,
            Self::InternalServerError => close_code::INTERNAL_SERVER_ERROR,
        }
    }

    /// The reason sent with the code; `None` where the driver supplies it
    /// (the validation error of a `4400`, the id of a `4409`, the hook's
    /// own reason of a `4403`).
    pub(crate) const fn reason(self) -> Option<&'static str> {
        Some(match self {
            Self::GoingAway => "Server shutting down",
            Self::MessageTooBig => "Message too big",
            Self::Unauthorized => "Unauthorized",
            Self::SubprotocolNotAcceptable => "Subprotocol not acceptable",
            Self::ConnectionInitialisationTimeout => "Connection initialisation timeout",
            Self::TooManyInitialisationRequests => "Too many initialisation requests",
            Self::InternalServerError => "Internal server error",
            Self::BadRequest | Self::Forbidden | Self::SubscriberAlreadyExists => return None,
        })
    }
}

/// Where a connection is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Upgraded; waiting for `connection_init` (the init timeout runs).
    AwaitingInit,
    /// `connection_init` received; the connection init hook is running.
    Initialising,
    /// Acknowledged: operations may run.
    Ready,
    /// The server is closing with this code: every operation is cancelled,
    /// what was queued before the close frame is flushed, incoming messages
    /// are ignored.
    Closing(CloseKind),
    /// The client sent a close frame first: every operation is cancelled,
    /// nothing more is written, and the socket's own reply to the close
    /// frame (RFC 6455 §5.5.1: "If an endpoint receives a Close frame and
    /// did not previously send a Close frame, the endpoint MUST send a
    /// Close frame in response"; axum's WebSocket queues it when it reads
    /// the frame) is flushed before the socket is released, within the
    /// close timeout.
    Answering,
    /// The socket is gone (closed by either side, or failed). Terminal.
    Closed,
}

impl Phase {
    /// Open: messages are read and acted upon.
    pub(crate) const fn is_open(self) -> bool {
        matches!(self, Self::AwaitingInit | Self::Initialising | Self::Ready)
    }
}

/// What the driver observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// The client did not offer the `graphql-transport-ws` subprotocol (`4406`).
    SubprotocolNotAcceptable,
    /// A `connection_init` message.
    Init,
    /// The connection init hook accepted the connection.
    HookAccepted,
    /// The connection init hook rejected it.
    HookRejected,
    /// The connection init hook panicked.
    HookPanicked,
    /// A `ping` message.
    Ping,
    /// A `pong` message.
    Pong,
    /// A `subscribe` message: whether an operation with its id is active,
    /// and whether the connection is at its operation limit.
    Subscribe { duplicate: bool, at_limit: bool },
    /// A `complete` message from the client.
    Complete,
    /// A message that does not decode or validate (`4400`).
    Invalid,
    /// A message over the size limit (`1009`).
    TooLarge,
    /// The init timeout expired (armed in `AwaitingInit` only: it is
    /// dropped when `connection_init` arrives).
    InitTimeout,
    /// The keep-alive interval elapsed (armed in `Ready` only), and whether
    /// the previous keep-alive `ping` is still queued, unsent.
    KeepAlive { ping_unsent: bool },
    /// Graceful server shutdown was signalled.
    Shutdown,
    /// The peer sent a close frame.
    CloseReceived,
    /// The peer is gone without a close frame (end of stream, or a read
    /// or write error).
    PeerClosed,
    /// Our close frame was written and flushed (or could not be).
    CloseSent,
}

/// What the driver does on a transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Nothing.
    None,
    /// Start the connection init hook with the message's payload.
    RunHook,
    /// Send `connection_ack` (with the hook's payload).
    Ack,
    /// Send `pong` (echoing the ping's payload).
    Pong,
    /// Send a keep-alive `ping`.
    Ping,
    /// Register and start the operation.
    Start,
    /// Answer the `subscribe` with an `error` message (too many
    /// operations); the connection stays open.
    Refuse,
    /// Cancel the operation the client completed (if active).
    Cancel,
    /// Cancel every operation and close with this code.
    Close(CloseKind),
    /// Cancel every operation and release the socket.
    Release,
    /// Cancel every operation, drop what is queued, and flush the socket's
    /// reply to the peer's close frame.
    Answer,
}

/// The connection's transition table. `None` for pairs that cannot happen
/// (the driver never sends them; it treats one as a bug).
///
/// Every open phase answers `ping`, ignores `pong`, and closes on an
/// invalid or oversized message, on shutdown and when the peer goes (a
/// close frame from the peer is answered: `Answering`). Before
/// acknowledgement a `subscribe` is `4401` (PROTOCOL.md "Subscribe":
/// "the server MUST close the socket with 4401: Unauthorized"), a second
/// `connection_init` is `4429` whether or not the first was acknowledged,
/// a `complete` is ignored (no operation can be active), and the init
/// timeout only runs until `connection_init` arrives, not while the init
/// hook runs (PROTOCOL.md "ConnectionInit": the timeout is for the
/// `ConnectionInit` message; the reference server's timer checks
/// `ctx.connectionInitReceived`, `src/server.ts`). A keep-alive `ping` is not queued while the
/// previous one is unsent (a client that does not read cannot grow the
/// queue). Once closing or answering, every message is ignored until our
/// close frame (or the socket's reply) is out.
#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::match_same_arms, clippy::too_many_lines)] // explicit exhaustive protocol table
pub(crate) const fn transition(phase: Phase, event: Event) -> Option<(Phase, Action)> {
    use Action as A;
    use CloseKind as K;
    use Event as E;
    use Phase as P;
    const fn close(kind: CloseKind) -> (Phase, Action) {
        (Phase::Closing(kind), Action::Close(kind))
    }
    Some(match phase {
        P::AwaitingInit => match event {
            E::SubprotocolNotAcceptable => close(K::SubprotocolNotAcceptable),
            E::Init => (P::Initialising, A::RunHook),
            E::Ping => (P::AwaitingInit, A::Pong),
            E::Pong | E::Complete => (P::AwaitingInit, A::None),
            E::Subscribe { .. } => close(K::Unauthorized),
            E::Invalid => close(K::BadRequest),
            E::TooLarge => close(K::MessageTooBig),
            E::InitTimeout => close(K::ConnectionInitialisationTimeout),
            E::Shutdown => close(K::GoingAway),
            E::CloseReceived => (P::Answering, A::Answer),
            E::PeerClosed => (P::Closed, A::Release),
            E::HookAccepted
            | E::HookRejected
            | E::HookPanicked
            | E::KeepAlive { .. }
            | E::CloseSent => return None,
        },
        P::Initialising => match event {
            E::Init => close(K::TooManyInitialisationRequests),
            E::HookAccepted => (P::Ready, A::Ack),
            E::HookRejected => close(K::Forbidden),
            E::HookPanicked => close(K::InternalServerError),
            E::Ping => (P::Initialising, A::Pong),
            E::Pong | E::Complete => (P::Initialising, A::None),
            E::Subscribe { .. } => close(K::Unauthorized),
            E::Invalid => close(K::BadRequest),
            E::TooLarge => close(K::MessageTooBig),
            E::Shutdown => close(K::GoingAway),
            E::CloseReceived => (P::Answering, A::Answer),
            E::PeerClosed => (P::Closed, A::Release),
            E::SubprotocolNotAcceptable | E::InitTimeout | E::KeepAlive { .. } | E::CloseSent => {
                return None;
            }
        },
        P::Ready => match event {
            E::Init => close(K::TooManyInitialisationRequests),
            E::Ping => (P::Ready, A::Pong),
            E::Pong => (P::Ready, A::None),
            E::Subscribe {
                duplicate: true, ..
            } => close(K::SubscriberAlreadyExists),
            E::Subscribe {
                duplicate: false,
                at_limit: true,
            } => (P::Ready, A::Refuse),
            E::Subscribe {
                duplicate: false,
                at_limit: false,
            } => (P::Ready, A::Start),
            E::Complete => (P::Ready, A::Cancel),
            E::Invalid => close(K::BadRequest),
            E::TooLarge => close(K::MessageTooBig),
            E::KeepAlive { ping_unsent: false } => (P::Ready, A::Ping),
            E::KeepAlive { ping_unsent: true } => (P::Ready, A::None),
            E::Shutdown => close(K::GoingAway),
            E::CloseReceived => (P::Answering, A::Answer),
            E::PeerClosed => (P::Closed, A::Release),
            E::SubprotocolNotAcceptable
            | E::HookAccepted
            | E::HookRejected
            | E::HookPanicked
            | E::InitTimeout
            | E::CloseSent => return None,
        },
        // Closing (or answering the peer's close): wait for the close frame
        // to go out.
        P::Closing(_) | P::Answering => match event {
            E::Init
            | E::Ping
            | E::Pong
            | E::Subscribe { .. }
            | E::Complete
            | E::Invalid
            | E::TooLarge
            | E::Shutdown
            | E::CloseReceived => (phase, A::None),
            E::CloseSent | E::PeerClosed => (P::Closed, A::Release),
            E::SubprotocolNotAcceptable
            | E::HookAccepted
            | E::HookRejected
            | E::HookPanicked
            | E::InitTimeout
            | E::KeepAlive { .. } => return None,
        },
        P::Closed => match event {
            E::SubprotocolNotAcceptable
            | E::Init
            | E::HookAccepted
            | E::HookRejected
            | E::HookPanicked
            | E::Ping
            | E::Pong
            | E::Subscribe { .. }
            | E::Complete
            | E::Invalid
            | E::TooLarge
            | E::InitTimeout
            | E::KeepAlive { .. }
            | E::Shutdown
            | E::CloseReceived
            | E::PeerClosed
            | E::CloseSent => return None,
        },
    })
}

/// Where one operation is, as seen by the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpStage {
    /// Registered under its id: the operation hook and `Server::subscribe`
    /// run; nothing sent yet.
    Registered,
    /// At least one `next` sent.
    Streaming,
    /// Its last frame (`complete` or `error`) was sent; the id is free.
    /// Terminal.
    Done,
    /// Cancelled before its last frame (the client's `complete`, or the
    /// connection closing): its response stream is dropped and no frame of
    /// it is sent any more; the id is free. Terminal.
    Cancelled,
}

/// What happened to an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpEvent {
    /// Its task produced a `next` frame and the socket is writing it.
    Next,
    /// Its task produced its `error` frame (a request error, or a panic)
    /// and the socket is writing it.
    Error,
    /// Its stream ended and the socket is writing `complete`.
    Complete,
    /// The client sent `complete` for it.
    ClientComplete,
    /// The connection is closing or closed.
    ConnectionClosed,
}

/// The operation's transition table.
///
/// The race PROTOCOL.md "Complete" asks about ("No further events,
/// relevant to the original subscription, should be sent through") is
/// decided here: a frame is written only while its operation is
/// `Registered` or `Streaming`, and the driver applies `Next` / `Error` /
/// `Complete` at the moment it hands the frame to the socket, in the same
/// task that handles the client's `complete`. A frame still queued when the
/// operation was cancelled finds it `Cancelled` (or its id reused by a newer
/// operation, which the driver tells apart by a serial number) and is
/// dropped.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn op_transition(stage: OpStage, event: OpEvent) -> Option<OpStage> {
    use OpEvent as E;
    use OpStage as S;
    Some(match stage {
        S::Registered | S::Streaming => match event {
            E::Next => S::Streaming,
            E::Error | E::Complete => S::Done,
            E::ClientComplete | E::ConnectionClosed => S::Cancelled,
        },
        S::Done | S::Cancelled => match event {
            E::Next | E::Error | E::Complete | E::ClientComplete | E::ConnectionClosed => {
                return None;
            }
        },
    })
}

impl OpStage {
    /// Whether a frame of this operation may still be sent.
    pub(crate) const fn may_send(self) -> bool {
        matches!(self, Self::Registered | Self::Streaming)
    }

    /// Apply `event`; a pair outside the table is a bug in the driver.
    #[track_caller]
    pub(crate) fn on(self, event: OpEvent) -> Self {
        match op_transition(self, event) {
            Some(next) => next,
            None => unreachable!("no operation transition from {self:?} on {event:?}"),
        }
    }
}

impl Phase {
    /// Apply `event`; a pair outside the table is a bug in the driver.
    #[track_caller]
    pub(crate) fn on(self, event: Event) -> (Self, Action) {
        match transition(self, event) {
            Some(next) => next,
            None => unreachable!("no connection transition from {self:?} on {event:?}"),
        }
    }
}
