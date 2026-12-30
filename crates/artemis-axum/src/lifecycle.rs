//! The explicit lifecycle of one GraphQL-over-HTTP request: where it is
//! ([`Stage`]), what each step observed ([`Event`]), the one transition
//! table between them ([`transition`]), and what is sent at the end
//! ([`Reply`]: status code, media type and `Allow`, decided in one place).
//!
//! [`crate::GraphQL::handle`] and the [`crate::GraphQLRequest`] extractor
//! both drive this machine; the media type is decided once per request by
//! [`negotiate`].
//!
//! The tables here are model-checked by `spec/HttpRequest.tla` and
//! `spec/Negotiation.tla`; no unit test compares them to the specs row by
//! row, so change both together. "§" below is the
//! GraphQL-over-HTTP draft (<https://graphql.github.io/graphql-over-http/draft/>);
//! "GraphQL over SSE" is the `graphql-sse` protocol
//! (<https://github.com/enisdenjo/graphql-sse/blob/master/PROTOCOL.md>),
//! whose distinct connections mode is a GraphQL-over-HTTP request answered
//! with `text/event-stream`. "Incremental delivery over HTTP" is the
//! `multipart/mixed` response of the GraphQL-over-HTTP incremental delivery
//! RFC (`rfcs/IncrementalDelivery.md` in the graphql-over-http repository):
//! a query or mutation whose `@defer` / `@stream` payloads are the parts.

use std::time::{Duration, Instant};

use http::header::ACCEPT;
use http::{HeaderMap, StatusCode};

use crate::format::ResponseFormat;

/// The request methods the machine distinguishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MethodKind {
    /// `GET` or `HEAD`: parameters in the query string, no mutations
    /// (§4.3). HEAD is answered as GET (RFC 9110 §9.3.2) without a body.
    Safe,
    /// `POST`: parameters in an `application/json` body (§4.4).
    Post,
    /// Anything else: `405` (§5.4).
    Other,
}

/// The operation types a GET or HEAD request may run: everything but
/// mutations (§4.3: "GET requests MUST NOT be used for executing mutation
/// operations"; subscriptions stay allowed for GraphQL over SSE).
pub(crate) const SAFE_METHOD_OPERATIONS: artemis_server::OperationTypes =
    artemis_server::OperationTypes::ALL.without(artemis_server::OperationTypes::MUTATION);

impl MethodKind {
    /// Restrict `request` to the operation types this method may run
    /// ([`artemis_server::Request::allowed_operations`]): no mutations for
    /// GET and HEAD, so the server refuses one whatever resolves the
    /// document (persisted operations, an instrumentation), after the
    /// transport's last look at it. Narrows, never widens.
    #[inline]
    pub(crate) fn restrict(self, request: &mut artemis_server::Request) {
        if self == Self::Safe {
            request.allowed_operations = request
                .allowed_operations
                .intersection(SAFE_METHOD_OPERATIONS);
        }
    }

    #[inline]
    pub(crate) fn of(method: &http::Method) -> Self {
        if *method == http::Method::GET || *method == http::Method::HEAD {
            Self::Safe
        } else if *method == http::Method::POST {
            Self::Post
        } else {
            Self::Other
        }
    }
}

/// The outcome of content negotiation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Negotiation {
    /// Serve the `GraphiQL` page (feature `graphiql`).
    Page,
    /// Answer as a GraphQL response in this media type.
    Format(ResponseFormat),
    /// Answer as an event stream (GraphQL over SSE, feature `sse`).
    EventStream,
    /// Answer as a `multipart/mixed` response (incremental delivery over
    /// HTTP).
    Multipart,
    /// Nothing supported is acceptable: `406`.
    NotAcceptable,
}

/// How an executed request is delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// One GraphQL response in this media type (`Server::execute`).
    Single(ResponseFormat),
    /// A `text/event-stream` of responses (`Server::subscribe`): any
    /// operation, its request errors included (GraphQL over SSE, distinct
    /// connections mode).
    EventStream,
    /// A `multipart/mixed` response of a query or mutation's payloads
    /// (`Server::execute_incremental`): the initial result and every
    /// subsequent `@defer` / `@stream` payload as one part each. A request
    /// error is a single GraphQL response, like [`Delivery::Single`]'s.
    Multipart,
}

/// Why a request was rejected before execution. Each kind has one status
/// code ([`Failure::status`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    /// No acceptable response media type: `406` (§5.1, §5.4).
    NotAcceptable,
    /// A method other than GET, HEAD and POST: `405` with
    /// `Allow: GET, HEAD, POST` (§5.4, RFC 9110 §15.5.6).
    MethodNotAllowed,
    /// A GET (or HEAD) selecting a mutation: `405` with `Allow: POST`
    /// (§4.3).
    MutationOverGet,
    /// A POST body that is not `application/json`: `415` (§5.4).
    UnsupportedMediaType,
    /// A POST body over the limit: `413` (§5.4).
    PayloadTooLarge,
    /// Reading a POST request body exceeded the request timeout: `408`
    /// (RFC 9110 §15.5.9).
    RequestTimeout,
    /// Not a GraphQL-over-HTTP request the server can interpret: malformed
    /// JSON or query string, a missing or ill-typed parameter, an
    /// unreadable body: `400` (§5.4, see `spec/README.md` on `422`).
    BadRequest,
}

impl Failure {
    /// The status code (§5.4).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn status(self) -> StatusCode {
        match self {
            Self::NotAcceptable => StatusCode::NOT_ACCEPTABLE,
            Self::MethodNotAllowed | Self::MutationOverGet => StatusCode::METHOD_NOT_ALLOWED,
            Self::UnsupportedMediaType => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::RequestTimeout => StatusCode::REQUEST_TIMEOUT,
            Self::BadRequest => StatusCode::BAD_REQUEST,
        }
    }

    /// The `Allow` header a `405` carries (§4.3 Note, RFC 9110 §15.5.6).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn allow(self) -> Option<&'static str> {
        match self {
            Self::MethodNotAllowed => Some("GET, HEAD, POST"),
            Self::MutationOverGet => Some("POST"),
            Self::NotAcceptable
            | Self::UnsupportedMediaType
            | Self::PayloadTooLarge
            | Self::RequestTimeout
            | Self::BadRequest => None,
        }
    }

    /// The media type its GraphQL error body is labelled with. A rejection
    /// is a GraphQL request error result, so it is
    /// `application/graphql-response+json` whatever was negotiated (§5.1:
    /// a legacy client is answered "as if the request had specified Accept:
    /// application/graphql-response+json, except any response that produces
    /// a 2xx status code" gets `application/json`). A `406` cannot be in an
    /// acceptable type; it says `application/json`, the type every client
    /// reads.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn format(self) -> ResponseFormat {
        match self {
            Self::NotAcceptable => ResponseFormat::Json,
            Self::MethodNotAllowed
            | Self::MutationOverGet
            | Self::UnsupportedMediaType
            | Self::PayloadTooLarge
            | Self::RequestTimeout
            | Self::BadRequest => ResponseFormat::GraphQLResponseJson,
        }
    }
}

/// What the parameter decoding of a GET (or HEAD) found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selection {
    /// Well-formed; `query` and `operationName` do not select a mutation.
    Query,
    /// Well-formed; they select a mutation.
    Mutation,
    /// Not well-formed.
    Failed(Failure),
}

/// What an executed request's response is, for the status code and
/// headers it is sent with: the one classification of its errors
/// ([`Event::of_response`], or [`Outcome::from_has_data`] from `has_data`
/// alone).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The result has `data`.
    Data,
    /// A request error (no `data`).
    RequestError,
    /// An APQ retry signal: `PERSISTED_QUERY_NOT_FOUND` (register the
    /// query) or `PERSISTED_QUERY_NOT_SUPPORTED` (send the full query).
    /// Apollo Server and Apollo Router send it as `200` with
    /// `Cache-Control: private, no-cache, must-revalidate`, so client and
    /// router retry logic sees it (a request error, which the
    /// GraphQL-over-HTTP draft would make `4xx`: see `spec/README.md`).
    PersistedRetry,
    /// A trusted-store miss, `PERSISTED_QUERY_NOT_IN_LIST`: a request
    /// error (`400`) that must not be cached either.
    PersistedNotInList,
    /// Execution aborted by a server or request timeout (`REQUEST_TIMEOUT`):
    /// `504 Gateway Timeout`.
    Timeout,
}

impl Outcome {
    /// The outcome of a result with or without `data` and no persisted
    /// operation error.
    pub(crate) const fn from_has_data(has_data: bool) -> Self {
        if has_data {
            Self::Data
        } else {
            Self::RequestError
        }
    }
}

/// `Cache-Control` of a persisted-operation error (Apollo Server and
/// Apollo Router send the same).
pub(crate) const PERSISTED_ERROR_CACHE_CONTROL: &str = "private, no-cache, must-revalidate";

/// What is sent. Terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reply {
    /// The `GraphiQL` page, `200 text/html`.
    Page,
    /// A rejection before execution (a GraphQL error body).
    Rejected(Failure),
    /// The context hook's own response, sent as is.
    Hook,
    /// The async context hook exceeded the request timeout: `504 Gateway
    /// Timeout` in `application/graphql-response+json`, before execution.
    ContextTimeout,
    /// The executed GraphQL response.
    Executed {
        format: ResponseFormat,
        outcome: Outcome,
    },
    /// An event stream, `200 text/event-stream`: the operation's responses
    /// as `next` events, then `complete` — a request error too, as one
    /// `next` carrying it (GraphQL over SSE: validation errors "MUST be
    /// reported through an accepted SSE connection").
    EventStream,
    /// A `200 multipart/mixed` response: one part per payload.
    Multipart,
}

impl Reply {
    /// The status code (§5.4): a result with `data` is `200` (it MUST be
    /// 2xx; see `spec/README.md` on `294`), one without is a request error
    /// and MUST be 4xx under every media type, `400` here, except the APQ
    /// retry signal, `200` as Apollo sends it ([`Outcome::PersistedRetry`]).
    /// `None` for [`Reply::Hook`] (the hook's own).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn status(self) -> Option<StatusCode> {
        match self {
            Self::Page
            | Self::EventStream
            | Self::Multipart
            | Self::Executed {
                outcome: Outcome::Data | Outcome::PersistedRetry,
                ..
            } => Some(StatusCode::OK),
            Self::Executed {
                outcome: Outcome::RequestError | Outcome::PersistedNotInList,
                ..
            } => Some(StatusCode::BAD_REQUEST),
            Self::Executed {
                outcome: Outcome::Timeout,
                ..
            }
            | Self::ContextTimeout => Some(StatusCode::GATEWAY_TIMEOUT),
            Self::Rejected(failure) => Some(failure.status()),
            Self::Hook => None,
        }
    }

    /// The GraphQL media type of the body: the negotiated one for a 2xx,
    /// `application/graphql-response+json` otherwise (§5.1, see
    /// [`Failure::format`]). `None` for the page, the event stream and the
    /// hook's response.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn format(self) -> Option<ResponseFormat> {
        match self {
            Self::Executed {
                format,
                outcome: Outcome::Data | Outcome::PersistedRetry,
            } => Some(format),
            Self::Executed {
                outcome: Outcome::RequestError | Outcome::PersistedNotInList | Outcome::Timeout,
                ..
            }
            | Self::ContextTimeout => Some(ResponseFormat::GraphQLResponseJson),
            Self::Rejected(failure) => Some(failure.format()),
            Self::Page | Self::EventStream | Self::Multipart | Self::Hook => None,
        }
    }

    /// The `Allow` header.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn allow(self) -> Option<&'static str> {
        match self {
            Self::Rejected(failure) => failure.allow(),
            Self::Page
            | Self::Hook
            | Self::ContextTimeout
            | Self::Executed { .. }
            | Self::EventStream
            | Self::Multipart => None,
        }
    }

    /// The `Cache-Control` header: persisted-operation errors must not be
    /// cached (a later request with the same hash or id may succeed).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn cache_control(self) -> Option<&'static str> {
        match self {
            Self::Executed {
                outcome: Outcome::PersistedRetry | Outcome::PersistedNotInList,
                ..
            } => Some(PERSISTED_ERROR_CACHE_CONTROL),
            Self::Executed {
                outcome: Outcome::Data | Outcome::RequestError | Outcome::Timeout,
                ..
            }
            | Self::Page
            | Self::Rejected(_)
            | Self::Hook
            | Self::ContextTimeout
            | Self::EventStream
            | Self::Multipart => None,
        }
    }
}

/// Where a request is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Request line and headers in hand.
    Received(MethodKind),
    /// A GET or HEAD whose response type is decided; its query string is
    /// decoded next.
    DecodingQuery(Delivery),
    /// A POST whose response type is decided; its `Content-Type` is checked
    /// next.
    CheckingContentType(Delivery),
    /// A POST with an `application/json` body, being read and decoded.
    ReadingBody(Delivery),
    /// A well-formed GraphQL request; the context hook runs next.
    Decoded(Delivery),
    /// The hook accepted it; it is executed (or subscribed) next.
    Executing(Delivery),
    /// Finished. Terminal.
    Done(Reply),
}

/// What a step observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// From `Received`: the result of [`negotiate`].
    Negotiated(Negotiation),
    /// From `DecodingQuery`.
    QueryDecoded(Selection),
    /// From `CheckingContentType`: whether it is `application/json`.
    ContentType(bool),
    /// From `ReadingBody`: the body read within the limit and decoded into
    /// well-formed parameters, or why not.
    BodyDecoded(Result<(), Failure>),
    /// From `Decoded`: whether the context hook (if any) accepted it.
    Context(bool),
    /// From `Decoded`: the request timeout expired before or during an async
    /// context hook.
    ContextTimedOut,
    /// From `Executing` a single response (or a multipart request's
    /// request error): what the response is.
    Executed(Outcome),
    /// From `Executing` an event stream: the response stream (or the
    /// request error in its place) is ready to send. From `Executing` a
    /// multipart response: the payload stream is ready to send.
    Streamed,
    /// From `Executing` (any delivery): the server refused the operation it
    /// selected because the request's operation types exclude it
    /// (`OPERATION_NOT_ALLOWED`; the transport excludes mutations for GET
    /// and HEAD). Nothing was executed. Answered as the GET's decode-time
    /// check answers a mutation it can see.
    Refused,
}

impl Event {
    /// What an executed (or refused) request's response is: [`Event::Refused`]
    /// for the server's refusal by the request's operation types
    /// ([`artemis_server::codes::OPERATION_NOT_ALLOWED`] on a response without
    /// `data`), else [`Event::Executed`] with the classified [`Outcome`].
    pub(crate) fn of_response(response: &artemis_server::Response) -> Self {
        use artemis_core::{Value, codes};
        if response.data.is_some() {
            return Self::Executed(Outcome::Data);
        }
        let mut outcome = Outcome::RequestError;
        for error in &response.errors {
            match error.extensions.get("code").and_then(Value::as_str) {
                Some(codes::OPERATION_NOT_ALLOWED) => return Self::Refused,
                Some(codes::PERSISTED_QUERY_NOT_FOUND | codes::PERSISTED_QUERY_NOT_SUPPORTED) => {
                    outcome = Outcome::PersistedRetry;
                }
                Some(codes::REQUEST_TIMEOUT) if outcome != Outcome::PersistedRetry => {
                    outcome = Outcome::Timeout;
                }
                Some(codes::PERSISTED_QUERY_NOT_IN_LIST) if outcome == Outcome::RequestError => {
                    outcome = Outcome::PersistedNotInList;
                }
                _ => {}
            }
        }
        Self::Executed(outcome)
    }
}

/// The request's transition table. `None` for pairs that cannot happen (the
/// drivers never send them; they treat one as a bug).
///
/// The order of the checks is the precedence of failures: negotiation
/// first (§5.1: 406 "and stop processing the request"), then the method,
/// then the parameters (for GET the mutation check needs well-formed
/// parameters; for POST `Content-Type` before the body is read, the size
/// limit while it is read, the JSON after), then the hook, then execution.
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::match_same_arms, clippy::too_many_lines)]
pub(crate) const fn transition(stage: Stage, event: Event) -> Option<Stage> {
    use Event as E;
    use Negotiation as N;
    use Stage as S;
    Some(match stage {
        S::Received(method) => match event {
            E::Negotiated(N::Page) => match method {
                MethodKind::Safe => S::Done(Reply::Page),
                MethodKind::Post | MethodKind::Other => return None,
            },
            E::Negotiated(N::NotAcceptable) => S::Done(Reply::Rejected(Failure::NotAcceptable)),
            E::Negotiated(N::Format(f)) => accepted(method, Delivery::Single(f)),
            E::Negotiated(N::EventStream) => accepted(method, Delivery::EventStream),
            E::Negotiated(N::Multipart) => accepted(method, Delivery::Multipart),
            E::QueryDecoded(_)
            | E::ContentType(_)
            | E::BodyDecoded(_)
            | E::Context(_)
            | E::ContextTimedOut
            | E::Executed(_)
            | E::Streamed
            | E::Refused => return None,
        },
        S::DecodingQuery(f) => match event {
            E::QueryDecoded(Selection::Query) => S::Decoded(f),
            E::QueryDecoded(Selection::Mutation) => {
                S::Done(Reply::Rejected(Failure::MutationOverGet))
            }
            E::QueryDecoded(Selection::Failed(failure)) => S::Done(Reply::Rejected(failure)),
            E::Negotiated(_)
            | E::ContentType(_)
            | E::BodyDecoded(_)
            | E::Context(_)
            | E::ContextTimedOut
            | E::Executed(_)
            | E::Streamed
            | E::Refused => return None,
        },
        S::CheckingContentType(f) => match event {
            E::ContentType(true) => S::ReadingBody(f),
            E::ContentType(false) => S::Done(Reply::Rejected(Failure::UnsupportedMediaType)),
            E::Negotiated(_)
            | E::QueryDecoded(_)
            | E::BodyDecoded(_)
            | E::Context(_)
            | E::ContextTimedOut
            | E::Executed(_)
            | E::Streamed
            | E::Refused => return None,
        },
        S::ReadingBody(f) => match event {
            E::BodyDecoded(Ok(())) => S::Decoded(f),
            E::BodyDecoded(Err(failure)) => S::Done(Reply::Rejected(failure)),
            E::Negotiated(_)
            | E::QueryDecoded(_)
            | E::ContentType(_)
            | E::Context(_)
            | E::ContextTimedOut
            | E::Executed(_)
            | E::Streamed
            | E::Refused => return None,
        },
        S::Decoded(f) => match event {
            E::Context(true) => S::Executing(f),
            E::Context(false) => S::Done(Reply::Hook),
            E::ContextTimedOut => S::Done(Reply::ContextTimeout),
            E::Negotiated(_)
            | E::QueryDecoded(_)
            | E::ContentType(_)
            | E::BodyDecoded(_)
            | E::Executed(_)
            | E::Streamed
            | E::Refused => return None,
        },
        S::Executing(delivery) => match delivery {
            Delivery::Single(format) => match event {
                E::Executed(outcome) => S::Done(Reply::Executed { format, outcome }),
                // The server's late refusal answers as the decode-time check.
                E::Refused => S::Done(Reply::Rejected(Failure::MutationOverGet)),
                E::Streamed
                | E::Negotiated(_)
                | E::QueryDecoded(_)
                | E::ContentType(_)
                | E::BodyDecoded(_)
                | E::Context(_)
                | E::ContextTimedOut => return None,
            },
            Delivery::EventStream => match event {
                E::Streamed => S::Done(Reply::EventStream),
                // The server's late refusal answers as the decode-time check.
                E::Refused => S::Done(Reply::Rejected(Failure::MutationOverGet)),
                E::Executed(_)
                | E::Negotiated(_)
                | E::QueryDecoded(_)
                | E::ContentType(_)
                | E::BodyDecoded(_)
                | E::Context(_)
                | E::ContextTimedOut => return None,
            },
            Delivery::Multipart => match event {
                E::Streamed => S::Done(Reply::Multipart),
                // The server's late refusal answers as the decode-time check.
                E::Refused => S::Done(Reply::Rejected(Failure::MutationOverGet)),
                // A request error or timeout: one GraphQL response (it has no payloads).
                E::Executed(outcome) => match outcome {
                    Outcome::RequestError
                    | Outcome::PersistedRetry
                    | Outcome::PersistedNotInList
                    | Outcome::Timeout => S::Done(Reply::Executed {
                        format: ResponseFormat::GraphQLResponseJson,
                        outcome,
                    }),
                    Outcome::Data => return None,
                },
                E::Negotiated(_)
                | E::QueryDecoded(_)
                | E::ContentType(_)
                | E::BodyDecoded(_)
                | E::Context(_)
                | E::ContextTimedOut => return None,
            },
        },
        S::Done(_) => match event {
            E::Negotiated(_)
            | E::QueryDecoded(_)
            | E::ContentType(_)
            | E::BodyDecoded(_)
            | E::Context(_)
            | E::ContextTimedOut
            | E::Executed(_)
            | E::Streamed
            | E::Refused => return None,
        },
    })
}

/// After a negotiation that found an acceptable response: the method
/// decides where the parameters are read from.
const fn accepted(method: MethodKind, delivery: Delivery) -> Stage {
    match method {
        MethodKind::Safe => Stage::DecodingQuery(delivery),
        MethodKind::Post => Stage::CheckingContentType(delivery),
        MethodKind::Other => Stage::Done(Reply::Rejected(Failure::MethodNotAllowed)),
    }
}

impl Stage {
    /// Apply `event`; a pair outside the table is a bug in the driver.
    #[inline]
    #[track_caller]
    pub(crate) fn on(self, event: Event) -> Self {
        match transition(self, event) {
            Some(next) => next,
            None => unreachable!("no transition from {self:?} on {event:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Request timeout budget clamping (spec/RequestTimeout.tla).

/// Configured timeout policy for a [`crate::GraphQL`] endpoint: an optional
/// per-endpoint override ([`crate::GraphQL::timeout`]) and the server-wide
/// default ([`artemis_server::Server::timeout`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimeoutPolicy {
    pub(crate) endpoint: Option<Duration>,
    pub(crate) server: Option<Duration>,
}

impl TimeoutPolicy {
    /// The effective configured timeout for this endpoint: the per-endpoint
    /// override when set, otherwise the server default.
    ///
    /// Mirrors `EffectiveConfigured` in `spec/RequestTimeout.tla`.
    #[inline]
    pub(crate) const fn effective_timeout(self) -> Option<Duration> {
        match self.endpoint {
            Some(t) => Some(t),
            None => self.server,
        }
    }
}

/// Clamped `(deadline, timeout)` pair returned by [`clamp_request_budget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RequestBudgetClamp {
    pub(crate) deadline: Option<Instant>,
    pub(crate) timeout: Option<Duration>,
}

/// Pure timeout-budget clamping transition for [`crate::GraphQL`]
/// (`spec/RequestTimeout.tla`: `NarrowDeadline` and `NarrowTimeout`).
///
/// - When `budget_deadline` is active (started on HTTP arrival from
///   `policy.effective_timeout()`), clamps `req_deadline` to
///   `min(req_deadline, budget_deadline)` so replacing or loosening `Request`
///   in a context hook never drops or resets the shared request deadline.
/// - When `policy.effective_timeout()` is active (whether configured on
///   [`crate::GraphQL::timeout`] or inherited from
///   [`artemis_server::Server::timeout`]), clamps `req_timeout` to
///   `min(req_timeout, effective)` so a context hook can never drop or loosen
///   the per-event timeout of live SSE subscriptions (where `artemis-core`
///   strips the setup `deadline` after `CreateSourceEventStream` and executes
///   each event with `event_timeout = exec.timeout`).
/// - A stricter deadline or timeout set by a context hook is always preserved.
#[inline]
pub(crate) fn clamp_request_budget(
    policy: TimeoutPolicy,
    budget_deadline: Option<Instant>,
    req_deadline: Option<Instant>,
    req_timeout: Option<Duration>,
) -> RequestBudgetClamp {
    let deadline = match (budget_deadline, req_deadline) {
        (Some(b), Some(d)) => Some(d.min(b)),
        (Some(b), None) => Some(b),
        (None, d) => d,
    };
    let timeout = match (policy.effective_timeout(), req_timeout) {
        (Some(cap), Some(t)) => Some(t.min(cap)),
        (Some(cap), None) => Some(cap),
        (None, t) => t,
    };
    RequestBudgetClamp { deadline, timeout }
}

// ---------------------------------------------------------------------------
// Content negotiation (spec/Negotiation.tla).

const EXACT: u8 = 3;

/// The match of one media type against an `Accept` header: the quality (in
/// thousandths) and specificity (0 = no range matches, 1 = `*/*`,
/// 2 = `type/*`, 3 = exact) of the most specific matching range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Match {
    pub(crate) q: u16,
    pub(crate) specificity: u8,
}

impl Match {
    pub(crate) const NONE: Self = Self {
        q: 0,
        specificity: 0,
    };

    /// RFC 9110 §12.5.1: the most specific matching range decides the
    /// quality; between two equally specific ranges the first is kept.
    const fn more_specific(self, other: Self) -> Self {
        if other.specificity > self.specificity {
            other
        } else {
            self
        }
    }

    /// `(q, specificity)`, compared lexicographically.
    const fn weight(self) -> (u16, u8) {
        (self.q, self.specificity)
    }
}

/// The four matches of an `Accept` header, from one scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AcceptMatches {
    /// At least one non-empty range was listed.
    pub(crate) seen_any: bool,
    pub(crate) gql: Match,
    pub(crate) json: Match,
    pub(crate) html: Match,
    /// `text/event-stream`.
    pub(crate) sse: Match,
    /// `multipart/mixed`.
    pub(crate) mixed: Match,
}

impl AcceptMatches {
    const NONE: Self = Self {
        seen_any: false,
        gql: Match::NONE,
        json: Match::NONE,
        html: Match::NONE,
        sse: Match::NONE,
        mixed: Match::NONE,
    };
}

/// A match of `q` thousandths at `specificity`.
const fn at(q: u16, specificity: u8) -> Match {
    Match { q, specificity }
}

/// `Accept` values clients commonly send verbatim (GraphQL clients, the
/// GraphQL-over-HTTP draft's recommendation, `fetch` and HTTP library
/// defaults, `EventSource`, incremental delivery), with the matches
/// [`scan_ranges`] finds in them: one length-switched match replaces
/// splitting and parsing them on every request.
fn common_accept(bytes: &[u8]) -> Option<AcceptMatches> {
    Some(match bytes {
        b"application/graphql-response+json" => AcceptMatches {
            seen_any: true,
            gql: at(1000, EXACT),
            json: Match::NONE,
            html: Match::NONE,
            sse: Match::NONE,
            mixed: Match::NONE,
        },
        b"application/json" => AcceptMatches {
            seen_any: true,
            gql: Match::NONE,
            json: at(1000, EXACT),
            html: Match::NONE,
            sse: Match::NONE,
            mixed: Match::NONE,
        },
        b"application/graphql-response+json, application/json" => AcceptMatches {
            seen_any: true,
            gql: at(1000, EXACT),
            json: at(1000, EXACT),
            html: Match::NONE,
            sse: Match::NONE,
            mixed: Match::NONE,
        },
        b"application/graphql-response+json, application/json;q=0.9" => AcceptMatches {
            seen_any: true,
            gql: at(1000, EXACT),
            json: at(900, EXACT),
            html: Match::NONE,
            sse: Match::NONE,
            mixed: Match::NONE,
        },
        b"*/*" => AcceptMatches {
            seen_any: true,
            gql: at(1000, 1),
            json: at(1000, 1),
            html: at(1000, 1),
            sse: at(1000, 1),
            mixed: at(1000, 1),
        },
        b"application/json, text/plain, */*" => AcceptMatches {
            seen_any: true,
            gql: at(1000, 1),
            json: at(1000, EXACT),
            html: at(1000, 1),
            sse: at(1000, 1),
            mixed: at(1000, 1),
        },
        b"text/event-stream" => AcceptMatches {
            seen_any: true,
            gql: Match::NONE,
            json: Match::NONE,
            html: Match::NONE,
            sse: at(1000, EXACT),
            mixed: Match::NONE,
        },
        b"multipart/mixed" => AcceptMatches {
            seen_any: true,
            gql: Match::NONE,
            json: Match::NONE,
            html: Match::NONE,
            sse: Match::NONE,
            mixed: at(1000, EXACT),
        },
        b"multipart/mixed;deferSpec=20220824,application/json"
        | b"multipart/mixed; deferSpec=20220824, application/json" => AcceptMatches {
            seen_any: true,
            gql: Match::NONE,
            json: at(1000, EXACT),
            html: Match::NONE,
            sse: Match::NONE,
            mixed: at(1000, EXACT),
        },
        _ => return None,
    })
}

/// Scan every `Accept` header once.
pub(crate) fn scan_accept(headers: &HeaderMap) -> AcceptMatches {
    let mut values = headers.get_all(ACCEPT).into_iter();
    let Some(first) = values.next() else {
        return AcceptMatches::NONE;
    };
    let Some(second) = values.next() else {
        if let Some(m) = common_accept(first.as_bytes()) {
            return m;
        }
        let mut m = AcceptMatches::NONE;
        scan_value(&mut m, first);
        return m;
    };
    let mut m = AcceptMatches::NONE;
    scan_value(&mut m, first);
    scan_value(&mut m, second);
    for value in values {
        scan_value(&mut m, value);
    }
    m
}

/// [`scan_accept`] without the [`common_accept`] shortcut: parse every
/// range of every `Accept` header.
#[cfg(test)]
pub(crate) fn scan_ranges(headers: &HeaderMap) -> AcceptMatches {
    let mut m = AcceptMatches::NONE;
    for value in headers.get_all(ACCEPT) {
        scan_value(&mut m, value);
    }
    m
}

fn scan_value(m: &mut AcceptMatches, value: &http::HeaderValue) {
    let Ok(text) = value.to_str() else { return };
    for range in text.split(',') {
        let range = range.trim();
        if range.is_empty() {
            continue;
        }
        m.seen_any = true;
        let Some(parsed) = MediaRange::parse(range) else {
            continue;
        };
        m.gql = m
            .gql
            .more_specific(parsed.matches("application", "graphql-response+json"));
        m.json = m.json.more_specific(parsed.matches("application", "json"));
        m.html = m.html.more_specific(parsed.matches("text", "html"));
        m.sse = m.sse.more_specific(parsed.matches("text", "event-stream"));
        m.mixed = m.mixed.more_specific(parsed.matches("multipart", "mixed"));
    }
}

/// The GraphQL media type for `m`, `None` when neither is acceptable.
/// No `Accept` at all is `application/json` (the draft lets the server
/// choose, §4.2 Note; legacy clients send none). Otherwise the higher
/// `(q, specificity)` wins; on a tie two exact ranges prefer
/// `application/graphql-response+json` and two wildcards `application/json`
/// (what legacy clients sending `*/*` expect).
pub(crate) const fn decide_format(m: AcceptMatches) -> Option<ResponseFormat> {
    if !m.seen_any {
        return Some(ResponseFormat::Json);
    }
    let (gql, json) = (m.gql.weight(), m.json.weight());
    if gql.0 == 0 && json.0 == 0 {
        return None;
    }
    let gql_wins = gql.0 > json.0
        || (gql.0 == json.0 && gql.1 > json.1)
        || (gql.0 == json.0 && gql.1 == json.1 && gql.1 == EXACT);
    Some(if gql_wins {
        ResponseFormat::GraphQLResponseJson
    } else {
        ResponseFormat::Json
    })
}

/// Decide the response: the page when it may be served (`page_candidate`:
/// the page is on, the method is GET or HEAD and the query string has no
/// `query`) and an explicit `text/html` is at least as acceptable as both
/// GraphQL types and both streams (§5.1 "the highest priority media type
/// listed that is supported"; ties go to the page, browsers list
/// `text/html` first); then the event stream when it is on
/// (`event_stream`) and an explicit `text/event-stream` is at least as
/// acceptable as both GraphQL types and `multipart/mixed` (ties go to the
/// stream: a client that lists it can read it, and it is the only way to
/// receive a subscription); then the multipart response when it is on
/// (`multipart`) and an explicit `multipart/mixed` is at least as
/// acceptable as both GraphQL types (ties go to it: a client lists it to
/// receive `@defer` / `@stream` payloads). A wildcard never selects either
/// stream, so `*/*` clients keep their JSON. Otherwise [`decide_format`].
pub(crate) const fn decide(
    m: AcceptMatches,
    page_candidate: bool,
    event_stream: bool,
    multipart: bool,
) -> Negotiation {
    let sse_q = if event_stream && m.sse.specificity == EXACT {
        m.sse.q
    } else {
        0
    };
    let mixed_q = if multipart && m.mixed.specificity == EXACT {
        m.mixed.q
    } else {
        0
    };
    let page = page_candidate
        && m.html.specificity == EXACT
        && m.html.q > 0
        && m.html.q >= m.gql.q
        && m.html.q >= m.json.q
        && m.html.q >= sse_q
        && m.html.q >= mixed_q;
    if page {
        return Negotiation::Page;
    }
    if sse_q > 0 && sse_q >= m.gql.q && sse_q >= m.json.q && sse_q >= mixed_q {
        return Negotiation::EventStream;
    }
    if mixed_q > 0 && mixed_q >= m.gql.q && mixed_q >= m.json.q {
        return Negotiation::Multipart;
    }
    match decide_format(m) {
        Some(f) => Negotiation::Format(f),
        None => Negotiation::NotAcceptable,
    }
}

/// Negotiate the response for a request's headers.
pub(crate) fn negotiate(
    headers: &HeaderMap,
    page_candidate: bool,
    event_stream: bool,
    multipart: bool,
) -> Negotiation {
    decide(
        scan_accept(headers),
        page_candidate,
        event_stream,
        multipart,
    )
}

struct MediaRange<'a> {
    kind: &'a str,
    subtype: &'a str,
    q: u16,
    charset_ok: bool,
}

impl<'a> MediaRange<'a> {
    fn parse(range: &'a str) -> Option<Self> {
        let mut parts = range.split(';');
        let (kind, subtype) = parts.next()?.trim().split_once('/')?;
        let mut q = 1000;
        let mut charset_ok = true;
        for param in parts {
            let Some((name, value)) = param.split_once('=') else {
                continue;
            };
            let name = name.trim();
            let value = value.trim().trim_matches('"');
            if name.eq_ignore_ascii_case("q") {
                q = parse_q(value)?;
            } else if name.eq_ignore_ascii_case("charset") {
                charset_ok = value.eq_ignore_ascii_case("utf-8");
            }
        }
        Some(Self {
            kind: kind.trim(),
            subtype: subtype.trim(),
            q,
            charset_ok,
        })
    }

    fn matches(&self, kind: &str, subtype: &str) -> Match {
        let specificity = if self.kind == "*" && self.subtype == "*" {
            1
        } else if !self.kind.eq_ignore_ascii_case(kind) {
            0
        } else if self.subtype == "*" {
            2
        } else if self.subtype.eq_ignore_ascii_case(subtype) {
            EXACT
        } else {
            0
        };
        // A range with a non-UTF-8 charset still shadows less specific
        // ranges, with an unusable quality.
        Match {
            specificity,
            q: if specificity == 0 || !self.charset_ok {
                0
            } else {
                self.q
            },
        }
    }
}

/// Parse a `qvalue` (`0`, `0.5`, `1.000`) into thousandths.
pub(crate) fn parse_q(value: &str) -> Option<u16> {
    let (int, frac) = value.split_once('.').unwrap_or((value, ""));
    if frac.len() > 3 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut thousandths: u16 = 0;
    for (i, b) in frac.bytes().enumerate() {
        thousandths += u16::from(b - b'0') * [100, 10, 1][i];
    }
    match int {
        "0" => Some(thousandths),
        "1" if thousandths == 0 => Some(1000),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use artemis_core::{GraphQLError, Value, codes};
    use http::{HeaderMap, HeaderValue, header::ACCEPT};

    use super::*;
    use ResponseFormat::{GraphQLResponseJson as Gql, Json};

    /// Exhaustively pins `Event::of_response`'s single-pass error-code
    /// precedence (`data` > `OPERATION_NOT_ALLOWED` > `PERSISTED_QUERY_NOT_FOUND`
    /// | `PERSISTED_QUERY_NOT_SUPPORTED` > `REQUEST_TIMEOUT` >
    /// `PERSISTED_QUERY_NOT_IN_LIST` > `RequestError`) across every sequence of
    /// up to three error codes.
    #[test]
    fn outcome_agrees_with_the_three_scans_on_every_error_sequence() {
        let all_codes = [
            None,
            Some("OTHER"),
            Some(codes::OPERATION_NOT_ALLOWED),
            Some(codes::PERSISTED_QUERY_NOT_FOUND),
            Some(codes::PERSISTED_QUERY_NOT_SUPPORTED),
            Some(codes::REQUEST_TIMEOUT),
            Some(codes::PERSISTED_QUERY_NOT_IN_LIST),
        ];
        let error = |code: Option<&str>| {
            let mut e = GraphQLError::new("e");
            if let Some(code) = code {
                e.extensions
                    .insert("code".to_owned(), Value::String(code.to_owned()));
            }
            e
        };
        let mut sequences: Vec<Vec<Option<&str>>> = vec![vec![]];
        for len in 1..=3 {
            let prev: Vec<_> = sequences
                .iter()
                .filter(|s| s.len() == len - 1)
                .cloned()
                .collect();
            for seq in prev {
                for c in all_codes {
                    let mut s = seq.clone();
                    s.push(c);
                    sequences.push(s);
                }
            }
        }
        for seq in &sequences {
            for has_data in [false, true] {
                let mut response =
                    artemis_server::Response::from_errors(seq.iter().map(|c| error(*c)).collect());
                if has_data {
                    response.data = Some(Value::Null);
                }
                let has = |set: &[&str]| seq.iter().any(|c| c.is_some_and(|c| set.contains(&c)));
                let expected = if has_data {
                    Event::Executed(Outcome::Data)
                } else if has(&[codes::OPERATION_NOT_ALLOWED]) {
                    Event::Refused
                } else if has(&[
                    codes::PERSISTED_QUERY_NOT_FOUND,
                    codes::PERSISTED_QUERY_NOT_SUPPORTED,
                ]) {
                    Event::Executed(Outcome::PersistedRetry)
                } else if has(&[codes::REQUEST_TIMEOUT]) {
                    Event::Executed(Outcome::Timeout)
                } else if has(&[codes::PERSISTED_QUERY_NOT_IN_LIST]) {
                    Event::Executed(Outcome::PersistedNotInList)
                } else {
                    Event::Executed(Outcome::RequestError)
                };
                assert_eq!(
                    Event::of_response(&response),
                    expected,
                    "{seq:?} has_data={has_data}"
                );
            }
        }
        assert_eq!(sequences.len(), 1 + 7 + 49 + 343);
    }

    /// Covers `negotiate` precedence rules across media types, q-values,
    /// specificity shadowing, wildcard tie-breaking, header order, and feature
    /// flags (`spec/Negotiation.tla`).
    #[test]
    fn negotiation_precedence_and_order_invariance() {
        use Negotiation::{EventStream as Sse, Format as F, Multipart, NotAcceptable as No, Page};
        type Case = (&'static [&'static str], [bool; 3], Negotiation);
        const ALL_FOUR: &[&str] = &[
            "text/html",
            "text/event-stream",
            "multipart/mixed",
            "application/json",
        ];
        const ALL_ON: [bool; 3] = [true, true, true];
        let cases: &[Case] = &[
            // Empty / absent Accept defaults to legacy JSON.
            (&[], ALL_ON, F(Json)),
            // Unrelated range only -> 406.
            (&["application/xml"], ALL_ON, No),
            // Exact tie prefers application/graphql-response+json; wildcard tie prefers application/json.
            (
                &["application/graphql-response+json", "application/json"],
                ALL_ON,
                F(Gql),
            ),
            (&["*/*"], ALL_ON, F(Json)),
            (&["application/*"], ALL_ON, F(Json)),
            // Higher q wins over higher specificity; more specific range shadows wildcard (even q=0).
            (
                &["application/graphql-response+json;q=0.5", "*/*;q=1"],
                ALL_ON,
                F(Json),
            ),
            (
                &["application/json;q=0", "application/*;q=1"],
                ALL_ON,
                F(Gql),
            ),
            (
                &[
                    "application/graphql-response+json;q=0",
                    "application/json;q=0",
                    "*/*;q=1",
                ],
                ALL_ON,
                No,
            ),
            // Specificity wins on equal q between exact and wildcard.
            (
                &["application/json;q=0.5", "application/*;q=0.5"],
                ALL_ON,
                F(Json),
            ),
            (
                &["application/graphql-response+json;q=0.5", "*/*;q=0.5"],
                ALL_ON,
                F(Gql),
            ),
            // Tie-breaking precedence among enabled features: Page > EventStream > Multipart > Format.
            (ALL_FOUR, [true, true, true], Page),
            (ALL_FOUR, [false, true, true], Sse),
            (ALL_FOUR, [false, false, true], Multipart),
            (ALL_FOUR, [false, false, false], F(Json)),
            // Higher q overrides tie-breaking order.
            (
                &[
                    "text/html;q=0.5",
                    "text/event-stream;q=1",
                    "multipart/mixed;q=0.5",
                ],
                ALL_ON,
                Sse,
            ),
            (
                &[
                    "text/html;q=0.5",
                    "text/event-stream;q=0.5",
                    "multipart/mixed;q=1",
                ],
                ALL_ON,
                Multipart,
            ),
            (
                &[
                    "text/html;q=0.5",
                    "multipart/mixed;q=0.5",
                    "application/json;q=1",
                ],
                ALL_ON,
                F(Json),
            ),
            // Neither the page nor a stream beats a more acceptable application/graphql-response+json.
            (
                &["text/html;q=0.5", "application/graphql-response+json"],
                ALL_ON,
                F(Gql),
            ),
            (
                &[
                    "text/event-stream;q=0.5",
                    "application/graphql-response+json",
                ],
                ALL_ON,
                F(Gql),
            ),
            (
                &["multipart/mixed;q=0.5", "application/graphql-response+json"],
                ALL_ON,
                F(Gql),
            ),
            // Disabled higher-priority feature with higher q does not block lower-priority enabled feature.
            (
                &["text/html;q=1", "text/event-stream;q=0.5"],
                [false, true, true],
                Sse,
            ),
            (
                &["text/event-stream;q=1", "multipart/mixed;q=0.5"],
                [true, false, true],
                Multipart,
            ),
            // Wildcards never select Page, EventStream, or Multipart.
            (&["text/*", "multipart/*"], ALL_ON, No),
        ];

        for &(ranges, [candidate, sse_on, mixed_on], expected) in cases {
            for reversed in [false, true] {
                let mut ordered: Vec<&str> = ranges.to_vec();
                if reversed {
                    ordered.reverse();
                }
                let mut headers = HeaderMap::new();
                if !ordered.is_empty() {
                    headers.insert(ACCEPT, ordered.join(", ").parse().unwrap());
                }
                assert_eq!(
                    negotiate(&headers, candidate, sse_on, mixed_on),
                    expected,
                    "{ordered:?} candidate={candidate} sse={sse_on} multipart={mixed_on}"
                );
            }
        }
    }

    fn negotiate_strs(accept: &[&str], candidate: bool) -> Negotiation {
        let mut headers = HeaderMap::new();
        for a in accept {
            headers.append(ACCEPT, a.parse().unwrap());
        }
        negotiate(&headers, candidate, true, true)
    }

    /// Header syntax the model abstracts away: several headers, parameters,
    /// case, charsets, malformed ranges and q-values.
    #[test]
    fn negotiation_parses_headers() {
        use Negotiation::{EventStream as Sse, Format as F, Multipart, NotAcceptable as No, Page};
        for (accept, expected) in [
            (&[][..], F(Json)),
            (&[""], F(Json)),
            (
                &[
                    "application/json",
                    "application/graphql-response+json;q=0.5",
                ],
                F(Json),
            ),
            (&["APPLICATION/JSON; Charset=UTF-8"], F(Json)),
            (&["application/json; charset=latin1"], No),
            (&["application/json;charset=latin1, */*"], F(Gql)),
            (&["application/json;q=2"], No),
            (&["application/json;q=1.0"], F(Json)),
            (&["application/json;q=0.0001"], No),
            (&["garbage, application/json"], F(Json)),
            (&["application/xml, text/*"], No),
            (&["application/json; version=2"], F(Json)),
            (&["application/json;q=0, application/json"], No),
            (&["text/html"], Page),
            (&["text/*"], No),
            (&["text/html;q=0, application/json"], F(Json)),
            (
                &["text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"],
                Page,
            ),
            (&["text/event-stream"], Sse),
            (&["Text/Event-Stream; charset=utf-8"], Sse),
            (&["text/event-stream; charset=latin1"], No),
            (&["text/event-stream", "application/json"], Sse),
            (&["text/event-stream;q=0.5, application/json"], F(Json)),
            (&["text/event-stream;q=0, */*"], F(Json)),
            (&["text/event-stream, text/html"], Page),
            (&["multipart/mixed"], Multipart),
            (
                &["multipart/mixed;deferSpec=20220824, application/json"],
                Multipart,
            ),
            (&["multipart/mixed;q=0.5, application/json"], F(Json)),
            (&["multipart/*, */*"], F(Json)),
            (&["Multipart/Mixed; charset=utf-8"], Multipart),
            (
                &["multipart/mixed; charset=latin1, application/json"],
                F(Json),
            ),
            (&["multipart/mixed, text/event-stream"], Sse),
            (&["multipart/mixed, text/event-stream;q=0.5"], Multipart),
        ] {
            assert_eq!(negotiate_strs(accept, true), expected, "{accept:?}");
        }
        assert_eq!(negotiate_strs(&["text/html"], false), No);
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, "text/event-stream".parse().unwrap());
        assert_eq!(negotiate(&headers, false, false, false), No);
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, "multipart/mixed".parse().unwrap());
        assert_eq!(negotiate(&headers, false, true, false), No);
    }

    #[test]
    fn common_accept_matches_scan_ranges() {
        for raw in [
            "application/graphql-response+json",
            "application/json",
            "application/graphql-response+json, application/json",
            "application/graphql-response+json, application/json;q=0.9",
            "*/*",
            "application/json, text/plain, */*",
            "text/event-stream",
            "multipart/mixed",
            "multipart/mixed;deferSpec=20220824,application/json",
            "multipart/mixed; deferSpec=20220824, application/json",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(ACCEPT, HeaderValue::from_static(raw));
            assert_eq!(
                common_accept(raw.as_bytes()),
                Some(scan_ranges(&headers)),
                "{raw}"
            );
            assert_eq!(scan_accept(&headers), scan_ranges(&headers), "{raw}");
        }
    }

    /// Exhaustively pins `TimeoutPolicy::effective_timeout` and
    /// `clamp_request_budget` against `EffectiveConfigured`, `NarrowDeadline`,
    /// and `NarrowTimeout` in `spec/RequestTimeout.tla` across every
    /// combination of `(endpoint, server, budget_deadline, req_deadline, req_timeout)`.
    #[test]
    fn timeout_budget_clamp_agrees_with_the_model() {
        let now = Instant::now();
        let d_stricter = Duration::from_millis(5);
        let d_short = Duration::from_millis(25);
        let d_long = Duration::from_secs(1);
        let d_looser = Duration::from_secs(10);

        let t_stricter = now + d_stricter;
        let t_budget = now + d_short;
        let t_looser = now + d_looser;

        let endpoints = [None, Some(d_short), Some(d_long)];
        let servers = [None, Some(d_short), Some(d_long)];
        let budgets = [None, Some(t_budget)];
        let req_deadlines = [None, Some(t_stricter), Some(t_budget), Some(t_looser)];
        let req_timeouts = [
            None,
            Some(d_stricter),
            Some(d_short),
            Some(d_long),
            Some(d_looser),
        ];

        let mut rows = 0usize;
        for endpoint in endpoints {
            for server in servers {
                let policy = TimeoutPolicy { endpoint, server };
                let expected_effective = endpoint.or(server);
                assert_eq!(
                    policy.effective_timeout(),
                    expected_effective,
                    "effective_timeout({endpoint:?}, {server:?})"
                );

                for budget_deadline in budgets {
                    for req_deadline in req_deadlines {
                        for req_timeout in req_timeouts {
                            let clamped = clamp_request_budget(
                                policy,
                                budget_deadline,
                                req_deadline,
                                req_timeout,
                            );

                            let expected_deadline = match (budget_deadline, req_deadline) {
                                (Some(b), Some(d)) => Some(d.min(b)),
                                (Some(b), None) => Some(b),
                                (None, d) => d,
                            };
                            let expected_timeout = match (expected_effective, req_timeout) {
                                (Some(cap), Some(t)) => Some(t.min(cap)),
                                (Some(cap), None) => Some(cap),
                                (None, t) => t,
                            };
                            assert_eq!(
                                clamped,
                                RequestBudgetClamp {
                                    deadline: expected_deadline,
                                    timeout: expected_timeout,
                                },
                                "({policy:?}, {budget_deadline:?}, {req_deadline:?}, {req_timeout:?})"
                            );

                            // Simulated `Server::execution_request_with`:
                            // `exec.timeout = request.timeout.or(server.timeout())`,
                            // which becomes `event_timeout` for live SSE subscription events.
                            let sse_event_timeout = clamped.timeout.or(server);
                            if let Some(cap) = expected_effective {
                                let ev = sse_event_timeout
                                    .expect("active budget must never drop SSE event_timeout");
                                assert!(
                                    ev <= cap,
                                    "hook loosened SSE event_timeout {ev:?} past cap {cap:?} for {policy:?}"
                                );
                                if let Some(t) = req_timeout
                                    && t < cap
                                {
                                    assert_eq!(ev, t, "hook tightening must be preserved");
                                }
                            } else {
                                assert_eq!(sse_event_timeout, req_timeout);
                            }

                            rows += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(rows, 3 * 3 * 2 * 4 * 5);
    }
}
