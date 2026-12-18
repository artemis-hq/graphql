//! [`GraphQLRequest`]: an axum extractor for GraphQL-over-HTTP requests.

use artemis_server::{
    FEDERATED_TRACING_HEADER_NAME, FederatedTracingRequest, Request, Server,
    persisted_query_not_supported_response,
};
use axum::extract::FromRequest;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};

use crate::format::ResponseFormat;
use crate::lifecycle::{Delivery, Event, Failure, MethodKind, Reply, Selection, Stage, negotiate};
use crate::params::{self, Params};
use crate::rejection::GraphQLRejection;
use crate::response::GraphQLResponse;

static FEDERATED_TRACING_HEADER: http::header::HeaderName =
    http::header::HeaderName::from_static(FEDERATED_TRACING_HEADER_NAME);

/// Parse the `apollo-federation-include-trace` HTTP header into a typed
/// [`artemis_server::FederatedTracingRequest`] context value.
///
/// Both [`crate::GraphQL`] and [`GraphQLRequest::execute`] attach this to
/// every request automatically when federated tracing is enabled on the server
/// ([`artemis_server::ServerBuilder::federated_tracing`]). Use this helper in
/// custom handlers that do not go through [`GraphQLRequest::execute`] (or when
/// registering `FederatedTracingInstrumentation` manually via
/// [`artemis_server::ServerBuilder::instrumentation`]).
#[inline]
pub fn federated_tracing_request(headers: &HeaderMap) -> Option<FederatedTracingRequest> {
    headers
        .get(&FEDERATED_TRACING_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(FederatedTracingRequest::from_header_value)
}

/// A decoded GET (or HEAD): its parameters, and whether its mutation check
/// still needs the server (`Pending`: it names a persisted operation and
/// the extractor has no server yet).
pub(crate) enum GetParams {
    Checked(Params),
    Pending(Params),
}

/// The refusal of a mutation over GET (or HEAD): `405` with `Allow: POST`,
/// whether the decode-time check saw the mutation or the server refused it
/// by the request's operation types.
pub(crate) fn mutation_over_get() -> GraphQLRejection {
    GraphQLRejection::new(
        Failure::MutationOverGet,
        "mutations cannot be executed over GET; use POST",
    )
}

/// The `artemis_server::Response` representation of [`mutation_over_get`],
/// carrying [`artemis_core::codes::OPERATION_NOT_ALLOWED`] so
/// [`GraphQLResponse`] classifies decode-time and execution-time refusals
/// identically from `(&response, format)` alone.
pub(crate) fn mutation_over_get_response() -> artemis_server::Response {
    artemis_server::Response::from_errors(vec![
        artemis_core::GraphQLError::new(mutation_over_get().message()).with_extension(
            "code",
            artemis_core::Value::from(artemis_core::codes::OPERATION_NOT_ALLOWED),
        ),
    ])
}

/// Where an extracted [`GraphQLRequest`] sits in the HTTP request lifecycle
/// (`src/lifecycle.rs`, `spec/HttpRequest.tla`, `spec/ExtractorResponse.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExtractStage {
    /// A POST request, decoded (`Stage::Decoded`); mutations are allowed.
    Post,
    /// A GET or HEAD request whose inline `query` was checked at decode time
    /// (`Stage::Decoded`); mutations remain forbidden (`MethodKind::Safe`).
    SafeDecoded,
    /// A GET or HEAD request naming a persisted operation whose decode-time
    /// mutation check still needs the server (`Stage::DecodingQuery`);
    /// mutations remain forbidden (`MethodKind::Safe`).
    SafePendingCheck,
}

impl ExtractStage {
    /// Map the decoded `(method, pending)` outcome of `from_request` into the
    /// explicit stage; `None` for combinations that cannot happen.
    pub(crate) const fn from_decoded(method: MethodKind, pending: bool) -> Option<Self> {
        match (method, pending) {
            (MethodKind::Post, false) => Some(Self::Post),
            (MethodKind::Safe, false) => Some(Self::SafeDecoded),
            (MethodKind::Safe, true) => Some(Self::SafePendingCheck),
            _ => None,
        }
    }

    /// The HTTP method class this request arrived with.
    pub(crate) const fn method(self) -> MethodKind {
        match self {
            Self::Post => MethodKind::Post,
            Self::SafeDecoded | Self::SafePendingCheck => MethodKind::Safe,
        }
    }

    /// Advance the lifecycle for [`GraphQLRequest::execute`]: returns the next
    /// [`Stage`] (`Executing` or `Done(Rejected(MutationOverGet))`) and whether
    /// `MethodKind::Safe.restrict` must be re-applied before calling
    /// `Server::execute`. `None` for invalid `(stage, selects_mutation)` pairs.
    pub(crate) const fn execute_step(
        self,
        format: ResponseFormat,
        selects_mutation: Option<bool>,
    ) -> Option<(Stage, bool)> {
        let delivery = Delivery::Single(format);
        match (self, selects_mutation) {
            (Self::Post, None) => {
                let Some(next) =
                    crate::lifecycle::transition(Stage::Decoded(delivery), Event::Context(true))
                else {
                    return None;
                };
                Some((next, false))
            }
            (Self::SafeDecoded, None) => {
                let Some(next) =
                    crate::lifecycle::transition(Stage::Decoded(delivery), Event::Context(true))
                else {
                    return None;
                };
                Some((next, true))
            }
            (Self::SafePendingCheck, Some(true)) => {
                let Some(next) = crate::lifecycle::transition(
                    Stage::DecodingQuery(delivery),
                    Event::QueryDecoded(Selection::Mutation),
                ) else {
                    return None;
                };
                Some((next, true))
            }
            (Self::SafePendingCheck, Some(false)) => {
                let Some(decoded) = crate::lifecycle::transition(
                    Stage::DecodingQuery(delivery),
                    Event::QueryDecoded(Selection::Query),
                ) else {
                    return None;
                };
                let Some(next) = crate::lifecycle::transition(decoded, Event::Context(true)) else {
                    return None;
                };
                Some((next, true))
            }
            _ => None,
        }
    }
}

/// Decode a GET (or HEAD) request's parameters, rejecting mutations
/// (`405`): inline `query` text always, a persisted operation when
/// `server` is given (else the check is [`GetParams::Pending`]).
pub(crate) fn decode_get(
    query_string: Option<&str>,
    server: Option<&Server>,
) -> Result<GetParams, GraphQLRejection> {
    let params = params::from_query_string(query_string.unwrap_or_default())?;
    match params::selects_mutation_for(
        &params.query,
        params.document_id.as_deref(),
        params.operation_name.as_deref(),
        &params.extensions,
        server,
    ) {
        Some(true) => Err(mutation_over_get()),
        Some(false) => Ok(GetParams::Checked(params)),
        None => Ok(GetParams::Pending(params)),
    }
}

/// The [`Event::QueryDecoded`] for a [`decode_get`] result; `None` while
/// the check is pending (the stage stays `DecodingQuery`).
pub(crate) fn query_event(decoded: &Result<GetParams, GraphQLRejection>) -> Option<Event> {
    Some(Event::QueryDecoded(match decoded {
        Ok(GetParams::Checked(_)) => Selection::Query,
        Ok(GetParams::Pending(_)) => return None,
        Err(r) if r.failure() == Failure::MutationOverGet => Selection::Mutation,
        Err(r) => Selection::Failed(r.failure()),
    }))
}

/// The [`Event::BodyDecoded`] for a read-and-decoded POST body.
#[inline]
pub(crate) fn body_event(decoded: &Result<Params, GraphQLRejection>) -> Event {
    Event::BodyDecoded(match decoded {
        Ok(_) => Ok(()),
        Err(r) => Err(r.failure()),
    })
}

/// The rejection for a request the machine finished right after
/// negotiation (`406`, or `405` for its method).
pub(crate) fn early_rejection(reply: Reply, method: &Method) -> GraphQLRejection {
    match reply {
        Reply::Rejected(Failure::NotAcceptable) => GraphQLRejection::not_acceptable(),
        Reply::Rejected(Failure::MethodNotAllowed) => GraphQLRejection::new(
            Failure::MethodNotAllowed,
            format!("method {method} is not supported; use GET, HEAD or POST"),
        ),
        other => unreachable!("not an early rejection: {other:?}"),
    }
}

/// After decoding: the parameters, or the rejection the machine finished
/// with.
#[inline]
pub(crate) fn finish_decoding(
    stage: Stage,
    decoded: Result<GetParams, GraphQLRejection>,
) -> Result<(Delivery, Params), GraphQLRejection> {
    match (stage, decoded) {
        (Stage::Decoded(delivery), Ok(GetParams::Checked(params))) => Ok((delivery, params)),
        (Stage::Done(Reply::Rejected(failure)), Err(rejection)) => {
            debug_assert_eq!(failure, rejection.failure());
            Err(rejection)
        }
        (stage, _) => unreachable!("not decoded: {stage:?}"),
    }
}

/// An axum extractor that decodes a GraphQL-over-HTTP request (GET query
/// parameters or a POST `application/json` body) into an
/// [`artemis_server::Request`] and negotiates the response media type from
/// `Accept`.
///
/// Use it in your own handler when you want axum extractors (state, auth,
/// headers) to build the request context; [`crate::GraphQL`] is the
/// ready-made service. The body limit is axum's
/// [`DefaultBodyLimit`](axum::extract::DefaultBodyLimit) (2 MiB unless you
/// layer another one).
///
/// Failures are a [`GraphQLRejection`] with the status code the
/// GraphQL-over-HTTP spec asks for.
///
/// ```
/// use artemis_axum::{GraphQLRequest, GraphQLResponse};
/// use artemis_server::Server;
/// use axum::extract::State;
/// use axum::http::HeaderMap;
/// use axum::routing::post;
/// use axum::Router;
///
/// struct Tenant(String);
///
/// async fn graphql(State(server): State<Server>, headers: HeaderMap, request: GraphQLRequest) -> GraphQLResponse {
///     let tenant = headers.get("x-tenant").and_then(|v| v.to_str().ok()).unwrap_or("public");
///     request.data(Tenant(tenant.to_owned())).execute(&server).await
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { tenant: String! }")
///     .query("tenant", |ctx| Ok(ctx.data::<Tenant>()?.0.clone()))
///     .build()
///     .unwrap();
/// let app: Router = Router::new().route("/graphql", post(graphql).get(graphql)).with_state(server);
/// ```
#[derive(Debug)]
pub struct GraphQLRequest {
    request: Request,
    format: ResponseFormat,
    stage: ExtractStage,
    federated_trace: Option<FederatedTracingRequest>,
}

impl GraphQLRequest {
    /// The decoded GraphQL request.
    pub const fn request(&self) -> &Request {
        &self.request
    }

    /// The decoded GraphQL request, mutably (to attach request data).
    pub const fn request_mut(&mut self) -> &mut Request {
        &mut self.request
    }

    /// The negotiated response media type.
    pub const fn format(&self) -> ResponseFormat {
        self.format
    }

    /// The parsed `apollo-federation-include-trace` header, if present and
    /// recognized.
    ///
    /// [`GraphQLRequest::execute`] attaches this to the request automatically
    /// when federated tracing is enabled on the server
    /// ([`artemis_server::ServerBuilder::federated_tracing`]). Callers that
    /// execute manually via [`into_parts`](Self::into_parts) can read it here
    /// before consuming the extractor and attach it with
    /// [`Request::data`](artemis_server::Request::data).
    pub const fn federated_trace(&self) -> Option<FederatedTracingRequest> {
        self.federated_trace
    }

    /// Attach a request-scoped value (see [`artemis_server::Request::data`]).
    #[must_use]
    pub fn data<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.request = self.request.data(value);
        self
    }

    /// Split into the GraphQL request and the negotiated media type.
    ///
    /// The request of a GET (or HEAD) may not run a mutation: its
    /// [`Request::allowed_operations`](artemis_server::Request::allowed_operations)
    /// excludes them, so the server refuses one whatever resolves its
    /// document (a persisted operation, which the extractor has no server
    /// to look up, or an instrumentation), with a request error coded
    /// [`OPERATION_NOT_ALLOWED`](artemis_server::codes::OPERATION_NOT_ALLOWED).
    /// Pair the response with the format in a
    /// [`GraphQLResponse::new`](crate::GraphQLResponse::new) to answer that
    /// refusal as [`GraphQLRequest::execute`] does (`405`, `Allow: POST`).
    /// Keep the restriction: widening `allowed_operations` lets a GET run a
    /// mutation.
    ///
    /// Because the extractor has no [`Server`] yet, the parsed
    /// `apollo-federation-include-trace` header is not attached to `request`;
    /// read [`federated_trace`](Self::federated_trace) beforehand if you
    /// execute manually on a server with federated tracing enabled.
    pub fn into_parts(mut self) -> (Request, ResponseFormat) {
        // Re-apply the GET/HEAD restriction in case the caller replaced or
        // widened `request` via `request_mut()`.
        self.stage.method().restrict(&mut self.request);
        (self.request, self.format)
    }

    /// Execute on `server` and pair the response with the negotiated media
    /// type.
    ///
    /// When federated tracing is enabled on `server`
    /// ([`artemis_server::ServerBuilder::federated_tracing`]), a recognized
    /// `apollo-federation-include-trace` header parsed during extraction is
    /// attached as [`FederatedTracingRequest`], matching [`crate::GraphQL`].
    ///
    /// A GET (or HEAD) naming a persisted mutation is refused here, with
    /// `405` and `Allow: POST`, as [`crate::GraphQL`] refuses it (GET
    /// parameters with inline `query` text were already checked by the
    /// extractor); one the server resolves to a mutation only when it
    /// executes (registered since, or resolved by an instrumentation) is
    /// refused by the server and answered the same way. A persisted request
    /// to a server that handles none is answered with
    /// `PERSISTED_QUERY_NOT_SUPPORTED`.
    pub async fn execute(mut self, server: &Server) -> GraphQLResponse {
        let selects_mutation = match self.stage {
            ExtractStage::SafePendingCheck => {
                let request = &self.request;
                Some(
                    params::selects_mutation_for(
                        &request.query,
                        request.document_id.as_deref(),
                        request.operation_name.as_deref(),
                        &request.extensions,
                        Some(server),
                    ) == Some(true),
                )
            }
            ExtractStage::Post | ExtractStage::SafeDecoded => None,
        };
        let Some((stage, restrict_safe)) = self.stage.execute_step(self.format, selects_mutation)
        else {
            unreachable!(
                "no execute transition from {:?} with {selects_mutation:?}",
                self.stage
            )
        };
        if restrict_safe {
            // Re-apply in case the handler replaced or widened `request` via
            // `request_mut()`, matching `GraphQL::respond` after the context
            // hook.
            self.stage.method().restrict(&mut self.request);
        }
        match stage {
            Stage::Done(Reply::Rejected(Failure::MutationOverGet)) => {
                GraphQLResponse::new(mutation_over_get_response(), self.format)
            }
            Stage::Executing(Delivery::Single(format)) => {
                if self.request.timer.is_none()
                    && server.timer().is_none()
                    && (self.request.timeout.is_some()
                        || self.request.deadline.is_some()
                        || server.timeout().is_some())
                {
                    self.request.timer = Some(crate::timer::transport_timer());
                }
                let response = if params::unsupported_persisted(&self.request, server) {
                    persisted_query_not_supported_response()
                } else {
                    if server.has_federated_tracing()
                        && let Some(trace) = self.federated_trace
                    {
                        self.request.data.insert(trace);
                    }
                    server.execute(self.request).await
                };
                GraphQLResponse::new(response, format)
            }
            other => unreachable!("unexpected stage in GraphQLRequest::execute: {other:?}"),
        }
    }
}

impl<S: Send + Sync> FromRequest<S> for GraphQLRequest {
    type Rejection = GraphQLRejection;

    /// Drives the same request lifecycle as [`crate::GraphQL`]
    /// (`src/lifecycle.rs`), without the page, event streams and the
    /// context hook: it yields one response.
    async fn from_request(
        req: axum::extract::Request,
        app_state: &S,
    ) -> Result<Self, Self::Rejection> {
        let method = MethodKind::of(req.method());
        let stage = Stage::Received(method).on(Event::Negotiated(negotiate(
            req.headers(),
            false,
            false,
            false,
        )));
        let (stage, decoded, federated_trace) = match stage {
            Stage::DecodingQuery(_) => {
                let federated_trace = federated_tracing_request(req.headers());
                let decoded = decode_get(req.uri().query(), None);
                let stage = query_event(&decoded).map_or(stage, |event| stage.on(event));
                (stage, decoded, federated_trace)
            }
            Stage::CheckingContentType(_) => {
                let checked = params::check_content_type(req.headers());
                let stage = stage.on(Event::ContentType(checked.is_ok()));
                if let Err(rejection) = checked {
                    (stage, Err(rejection), None)
                } else {
                    let federated_trace = federated_tracing_request(req.headers());
                    let decoded = match Bytes::from_request(req, app_state).await {
                        Ok(body) => params::from_json_body(&body),
                        Err(e) if e.status() == StatusCode::PAYLOAD_TOO_LARGE => Err(
                            GraphQLRejection::new(Failure::PayloadTooLarge, e.body_text()),
                        ),
                        Err(e) => Err(GraphQLRejection::new(
                            Failure::BadRequest,
                            format!("failed to read the request body: {}", e.body_text()),
                        )),
                    };
                    (
                        stage.on(body_event(&decoded)),
                        decoded.map(GetParams::Checked),
                        federated_trace,
                    )
                }
            }
            Stage::Done(reply) => return Err(early_rejection(reply, req.method())),
            stage => unreachable!("after negotiation: {stage:?}"),
        };
        let (delivery, params, pending) = match (stage, decoded) {
            // The GET's mutation check finishes in `execute`.
            (Stage::DecodingQuery(delivery), Ok(GetParams::Pending(params))) => {
                (delivery, params, true)
            }
            (stage, decoded) => {
                let (delivery, params) = finish_decoding(stage, decoded)?;
                (delivery, params, false)
            }
        };
        let Some(extract_stage) = ExtractStage::from_decoded(method, pending) else {
            unreachable!("invalid extract stage for ({method:?}, pending={pending})")
        };
        let Delivery::Single(format) = delivery else {
            unreachable!("event streams are not negotiated here")
        };
        let mut request = params.into_request();
        // A GET (or HEAD) may not run a mutation, whoever executes it.
        extract_stage.method().restrict(&mut request);
        Ok(Self {
            request,
            format,
            stage: extract_stage,
            federated_trace,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins every `(MethodKind, pending)` pair of `ExtractStage::from_decoded`
    /// to `spec/ExtractorResponse.tla`.
    #[test]
    fn extract_stage_from_decoded_is_pinned() {
        for method in [MethodKind::Safe, MethodKind::Post, MethodKind::Other] {
            for pending in [false, true] {
                let expected = match (method, pending) {
                    (MethodKind::Post, false) => Some(ExtractStage::Post),
                    (MethodKind::Safe, false) => Some(ExtractStage::SafeDecoded),
                    (MethodKind::Safe, true) => Some(ExtractStage::SafePendingCheck),
                    _ => None,
                };
                assert_eq!(
                    ExtractStage::from_decoded(method, pending),
                    expected,
                    "({method:?}, {pending})"
                );
            }
        }
    }

    /// Pins every `(ExtractStage, selects_mutation)` pair of
    /// `ExtractStage::execute_step` to `spec/ExtractorResponse.tla`.
    #[test]
    fn extract_stage_execute_step_is_pinned() {
        let stages = [
            ExtractStage::Post,
            ExtractStage::SafeDecoded,
            ExtractStage::SafePendingCheck,
        ];
        for format in [ResponseFormat::Json, ResponseFormat::GraphQLResponseJson] {
            for stage in stages {
                assert_eq!(
                    stage.method(),
                    match stage {
                        ExtractStage::Post => MethodKind::Post,
                        ExtractStage::SafeDecoded | ExtractStage::SafePendingCheck => {
                            MethodKind::Safe
                        }
                    }
                );
                for selects in [None, Some(false), Some(true)] {
                    let expected = match (stage, selects) {
                        (ExtractStage::Post, None) => {
                            Some((Stage::Executing(Delivery::Single(format)), false))
                        }
                        (ExtractStage::SafeDecoded, None)
                        | (ExtractStage::SafePendingCheck, Some(false)) => {
                            Some((Stage::Executing(Delivery::Single(format)), true))
                        }
                        (ExtractStage::SafePendingCheck, Some(true)) => {
                            Some((Stage::Done(Reply::Rejected(Failure::MutationOverGet)), true))
                        }
                        _ => None,
                    };
                    assert_eq!(
                        stage.execute_step(format, selects),
                        expected,
                        "({stage:?}, {format:?}, {selects:?})"
                    );
                }
            }
        }
    }
}
