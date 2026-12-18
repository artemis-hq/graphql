# Model-checked state machines

TLA+ specifications for the request lifecycle of `artemis-axum` and its
streaming transports. "§" is the
[GraphQL-over-HTTP draft](https://graphql.github.io/graphql-over-http/draft/)
(the working draft as fetched on 2026-12-05; quotes are from that text).

- [`HttpRequest.tla`](HttpRequest.tla) models one request through
  `GraphQL::handle` (`src/service.rs`) and, without the page and the hook,
  `GraphQLRequest::from_request` (`src/extract.rs`). The request is one
  `Stage` (`src/lifecycle.rs`): `Received(method)`, then the page, a `406`
  or a `405`, or `DecodingQuery` (GET, HEAD) / `CheckingContentType` →
  `ReadingBody` (POST), then `Decoded`, `Executing` and `Done(Reply)`. It
  only moves through `lifecycle::transition` (one action per step), and
  what is sent (status, media type, `Allow`) is one table on the final
  `Reply` (`Respond`). The order of the steps is the precedence of
  failures: `406` first (§5.1 "Respond with a 406 Not Acceptable status code
  and stop processing the request"), then the method, then the parameters
  (GET: well-formedness before the mutation check, which needs the
  parameters; POST: `Content-Type`, then the size limit while reading, then
  the JSON), then the context hook, then execution. The model chooses every
  input a step reads (`Accept` qualities, method, the page switch, the
  `query` key, the query string, `Content-Type`, declared and actual body
  size, the body, the hook's verdict, whether the result has `data`) and
  checks:
  - `RequestErrorIsNot2xx`, `DataIs2xx`: §5.4 "If the GraphQL result does
    not contain the data entry ... the server MUST reply with an appropriate
    4xx or 5xx status code", and with non-null data "MUST reply with a 2xx".
  - `Non2xxIsGraphQLResponseJson`, `SuccessIsNegotiated`: §5.1, a legacy
    client (`application/json`, or no `Accept`) is answered "as if the
    request had specified Accept: application/graphql-response+json, except
    any response that produces a 2xx status code should replace the
    Content-Type header with Content-Type: application/json".
  - `PageRespectsAccept`, `NegotiatedIsPreferred`, `PageOnlyWithoutQuery`,
    `NotAcceptableIffNothingAcceptable`: §5.1 "the server MUST respect the
    given Accept header and attempt to encode the response in the highest
    priority media type listed that is supported by the server"; a request
    carrying `query` is never answered with the page.
  - `HeadIsServed`: RFC 9110 §9.1 "All general-purpose servers MUST support
    the methods GET and HEAD", which the draft defers to (§5 Note).
  - `NoMutationOverSafeMethod`: §4.3 "GET requests MUST NOT be used for
    executing mutation operations."
  - `AllowIff405` (§4.3 Note, RFC 9110 §15.5.6), `ExecutesOnlyWellFormed`,
    `ReplyIffDone`, `DoneIsFinal`, and that every request finishes.
  - `SubscriptionIsRequestError`: a subscription operation, selected by a
    GET's parameters (decoded like a query: `selects_mutation` only tells
    mutations apart) or carried by a POST body, is executed and answered
    with the server's request error: `400`,
    `application/graphql-response+json`, no `Allow`; never a `2xx` or a
    `405` (probes `ProbeSubscriptionOverGet`, `ProbeSubscriptionOverPost`).
    This now holds for requests that did not negotiate an event stream.
  - `StreamIs200`, `StreamRespectsAccept`, `MalformedIsNotStreamed` (feature
    `sse`, modelled by `sseOn`): a request whose `Accept` lists
    `text/event-stream` exactly, ranked at least as high as the GraphQL
    types, is answered `200 text/event-stream` (`Reply::EventStream`) once
    it decoded and passed the hook, whatever operation it carries;
    graphql-sse PROTOCOL.md "Validation" requires request (GraphQL) errors
    to be reported "through an accepted SSE connection" as a `next` event,
    so a request error is streamed too, while a malformed request (bad
    method, `Content-Type`, size, JSON, parameters) keeps its `4xx`. Probes
    `ProbeSubscriptionStreams`, `ProbeStreamedRequestError`,
    `ProbeStreamRejected`.
  - `MultipartRespectsAccept`, `MultipartHasData` (incremental delivery,
    `GraphQL::multipart`, modelled by `mixedOn`): a request whose `Accept`
    lists `multipart/mixed` exactly, ranked at least as high as the GraphQL
    types and above `text/event-stream`, is executed by
    `Server::execute_incremental` (`Delivery::Multipart`) and answered
    `200 multipart/mixed` (`Reply::Multipart`) when it has payloads; a
    request error (a subscription among them) has none and is one GraphQL
    response, `400 application/graphql-response+json`, as without
    multipart. Probes `ProbeMultipart`, `ProbeMultipartRequestError`.

  - Persisted operations (PRs #52, #53, #57; this pass). Since PR #53 a
    request may carry only a persisted identifier (`documentId`, or
    `extensions.persistedQuery` without `query`) that the server resolves
    from its store when it executes. The model adds the entry point
    (`GraphQL` service or `GraphQLRequest` extractor), the server's
    persisted mode (none, built-in `PersistedOperations`, a custom
    `REQUEST`-phase instrumentation), what the request carries (`query`
    text, `query: ""`, an identifier), what a GET's check peeks in the store
    when it is decoded, and what execution resolves; and the execution
    outcome is one of four (`Outcome` in `lifecycle.rs`: `data`, a request
    error, an APQ retry signal, a trusted-store miss), classified once and
    sent through the reply table, which now also gives `Cache-Control`.
    New rules: `ApqRetryIs200`, `NotInListIs400`,
    `NoCacheOnlyForPersistedErrors` (`200` + `Cache-Control: private,
    no-cache, must-revalidate` for `PERSISTED_QUERY_NOT_FOUND` /
    `PERSISTED_QUERY_NOT_SUPPORTED`, `400` + the same for
    `PERSISTED_QUERY_NOT_IN_LIST`, as Apollo Server and Apollo Router send
    them; nothing else carries it), `EmptyQueryIsRequestError`,
    `NotSupportedOnlyForIdentifiers`; `NoMutationOverSafeMethod` is now
    about the operation *executed*, not the one the check saw (§4.3;
    Appendix A repeats it for `documentId`). Eleven new probes reach an
    APQ retry, a not-in-list miss, the unsupported answer, a persisted hit
    over GET, a persisted mutation refused by the service and by the
    extractor, an empty `query`, a persisted mutation over POST, an APQ
    retry as an event stream and under multipart, and a custom resolver
    over GET. A GET naming a persisted operation through the extractor
    (which has no server when it decodes) stays in `DecodingQuery`;
    `GraphQLRequest::execute` sends `QueryDecoded` once it has the server
    (`ResolveAtExecute`).
  - `RequestErrorIsNot2xx` has one exception, the APQ retry signal: §5.4
    says a result without `data` "MUST" be 4xx, Apollo's APQ protocol (PR
    #53's sources: Apollo Server `requestPipeline.ts`, Apollo Router
    `layers/apq`) sends it as `200` so clients and routers retry. The two
    specifications conflict; the crate follows Apollo, as PR #53 decided.
    Recorded here, not changed (M-2).
  - `SuccessIsNegotiated` has one exception too (M-1): an APQ retry to a
    request that negotiated `multipart/mixed` is `200` labelled
    `application/graphql-response+json` (the multipart request-error
    path), which the client may not have listed (Apollo Client sends
    `multipart/mixed;deferSpec=20220824, application/json`). PR #53's
    rule, "200 in the negotiated media type", has no JSON type to use when
    multipart was negotiated. Reported, not changed; pinned by
    `tests/persisted_states.rs`
    `an_apq_retry_under_multipart_is_labelled_graphql_response_json`.

  - Timeouts (`Failure::RequestTimeout`, `Event::ContextTimedOut`,
    `Reply::ContextTimeout`, `Outcome::Timeout`): `ReadBody` may reject with
    `408 Request Timeout` (`application/graphql-response+json`, `~executed`),
    `Context` may time out with `Event::ContextTimedOut` ->
    `Reply::ContextTimeout` (`504 Gateway Timeout`,
    `application/graphql-response+json`, `~executed`, never streamed), and
    `Executing` may finish with `Outcome::Timeout` (`504` for single and
    pre-stream multipart responses; `200 text/event-stream` carrying a single
    `next` with `REQUEST_TIMEOUT` + `complete` for SSE). Checked by
    `RequestTimeoutIs408`, `ContextTimeoutIs504`, `ExecutionTimeoutIs504`,
    and 6 timeout probes (`ProbeRequestTimeout408`, `ProbeContextTimeout504`,
    `ProbeContextTimeoutSse`, `ProbeExecTimeout504`,
    `ProbeMultipartTimeout504`, `ProbeSseExecTimeout`).

  Pinned by `lifecycle::tests::transition_agrees_with_the_model_on_every_pair`
  (all 45 × 35 `(Stage, Event)` pairs, 124 defined),
  `lifecycle::tests::reply_table_agrees_with_the_model` (every `Reply`,
  `Cache-Control` included) and
  `lifecycle::tests::outcome_agrees_with_the_three_scans_on_every_error_sequence`
  (exhaustive over every sequence of up to three error codes across
  `OPERATION_NOT_ALLOWED`, persisted codes, `REQUEST_TIMEOUT`, and plain errors,
  with and without `data`).
- [`asis/HttpRequestPersistedAsIs.cfg`](asis/HttpRequestPersistedAsIs.cfg)
  (`Fixed = FALSE`): `HttpRequest.tla` for the code as PRs #52, #53 and #57
  left it. It reports:
  - `EmptyQueryIsRequestError` and `NotSupportedOnlyForIdentifiers` (P-1,
    5 steps: `GET ?query=`, or a POST `{"query":""}`, to a server without
    persisted operations): the transport took an empty `query` for a
    persisted request and answered `200 PERSISTED_QUERY_NOT_SUPPORTED`,
    telling the client to retry with the query it had just sent (before
    PR #53: executed, a syntax error, `400`). The same in
    `GraphQLRequest::execute` and over WebSocket. Reproduced by
    `tests/persisted_states.rs`
    `an_empty_query_is_a_request_error_not_an_apq_signal`,
    `an_empty_query_is_a_request_error_through_the_extractor` and
    `ws::an_empty_query_is_a_syntax_error_over_websocket`. Fixed: one rule,
    `params::unsupported_persisted` (no `query` text *and* a persisted
    identifier *and* a server that resolves none), used by all four
    routes.
  - `NoMutationOverSafeMethod` (P-2, 5 steps: a GET naming a persisted
    mutation, by `documentId` or APQ hash, through the `GraphQLRequest`
    extractor): the extractor decodes without a server
    (`decode_get(query, None)`), so the check PR #53 added for persisted
    operations never ran there and the mutation was executed over GET.
    Reproduced by `the_extractor_refuses_a_persisted_mutation_over_get`
    and `the_extractor_refuses_an_apq_mutation_over_get`. Fixed: the
    extractor leaves such a GET in `DecodingQuery` and
    `GraphQLRequest::execute` finishes the check with the server (`405`,
    `Allow: POST`, the rejection's body). A handler that executes
    `GraphQLRequest::into_parts` itself skips that check, but the request
    it gets still carries the operation guard below, so the server refuses
    the mutation (documented there).
- WebSocket `subscribe` (P-3): the unsupported answer was decided before
  the connection's context hook, so a refusing hook (authentication) was
  hidden behind `PERSISTED_QUERY_NOT_SUPPORTED` over WebSocket while HTTP
  ran the hook first. Now decided after the hook, as over HTTP, by the same
  function. `WsConnection.tla` abstracts message contents and the hook's
  verdict, so it is unchanged; reproduced by
  `ws::the_context_hook_runs_before_the_unsupported_answer_over_websocket`.
- [`HttpRequestOpenEnv.cfg`](HttpRequestOpenEnv.cfg) (`OpenEnv = TRUE`,
  `Guard = TRUE`): the store may change between a GET's check and
  execution, and a custom resolver may resolve a GET to a mutation. Two
  ways a persisted mutation ran over GET, which no check in the transport
  can close (the server chooses the document after the transport's last
  look):
  - O-1: the check peeks the APQ cache when the GET is decoded; the server
    resolves the hash again when it executes. A hash registered in between
    (by a concurrent POST; deterministically, while an async context hook
    awaits) was a mutation executed over GET. The same for a custom
    `OperationStore` whose entry changes.
  - O-2: a custom `REQUEST`-phase instrumentation that resolves
    `documentId` itself is opaque to the transport, which can only peek
    the built-in store.

  Fixed with an execution-time guard (`Guard`): the transport marks a GET
  or HEAD request with `Request::allowed_operations` (every type but
  `mutation`; the service again after the context hook, the extractor in
  `from_request`), and `artemis-core` refuses a selected operation of
  another type in `prepare_operation_parts`, before validation (so a
  refused APQ registration registers nothing), with the request error
  `OPERATION_NOT_ALLOWED`. The transport classifies that response
  (`Event::Refused`) and answers exactly as the decode-time check does:
  `405`, `Allow: POST`, the same body and media type, for a single
  response, an event stream (before any event) and multipart alike
  (`Reply::Rejected(Failure::MutationOverGet)`). Subscriptions over GET
  still stream. New rules `LateRefusalIsTheEarlyOne`,
  `RefusedOnlyOverSafeMethod`; new probes `ProbeLateRefusal` (and
  `…Extractor`, `…Head`, `…Stream`, `…Multipart`, `…Custom`) and
  `ProbeSubscriptionStreamsOverGet`, each reached. 2,138,154 distinct
  states, no violation. Reproduced and pinned by `tests/persisted_states.rs`
  `a_mutation_registered_between_the_check_and_execution_is_not_run_over_get`
  and `a_custom_resolver_does_not_run_a_mutation_over_get` (no longer
  `#[ignore]`d) and `tests/get_mutation_guard.rs` (every delivery, GET and
  HEAD, the extractor and `into_parts`, a replacing context hook, a forced
  interleaving of a registering POST with a GET and an unforced race).
- [`asis/HttpRequestOpenEnvAsIs.cfg`](asis/HttpRequestOpenEnvAsIs.cfg)
  (`Guard = FALSE`): the code before the guard. `NoMutationOverSafeMethod`
  fails in 5 steps.
- Transports compared (persisted requests). The four entry points decode
  the same members; what each does with them:

  | Request | POST JSON | GET | SSE (`GraphQL`) | WebSocket `subscribe` |
  |---|---|---|---|---|
  | `query` text | executed | executed; a mutation `405` | streamed | subscribed |
  | `query: ""` (or `?query=`), no identifier | executed: syntax error `400` | the same | streamed request error | `error` |
  | `query` absent or `null`, no identifier | `400` "missing query" | `400` | `400` | `4400` close |
  | identifier only (`documentId`, `sha256:` prefix included, or `extensions.persistedQuery`), persisted on | server resolves (hit, retry `200`, not in list `400`) | the same; a stored mutation `405` (peeked; O-1, O-2) | streamed | subscribed or `error` |
  | identifier only, persisted off, no custom `REQUEST` hook | `200 PERSISTED_QUERY_NOT_SUPPORTED` (after the context hook) | the same | streamed `next` with it | `error` with it (after the hook) |
  | `documentId` and `extensions.persistedQuery`, persisted on | server: `BAD_REQUEST` `400` | the same | streamed | `error` |
  | `query` and `documentId`, persisted on | server: `CANNOT_SEND_PQ_ID_AND_BODY` (`PERSISTED_QUERY_ONLY` in allow-list mode) `400` | the same (text checked for a mutation) | streamed | `error` |
  | `query` and an identifier, persisted off | `query` executed, identifier ignored | the same | streamed | subscribed |
  | `documentId` not a string | `400` | n/a (always a string) | `400` | `4400` close |

  `documentId: ""` (or `?documentId=`) counts as absent everywhere. An
  `extensions` member without `persistedQuery` is not an identifier. The
  `GraphiQL` page is never served to a GET with a `query`, `documentId` or
  `extensions` key (`params::has_query_key`, `PageOnlyWithoutQuery`), so a
  persisted GET reaches execution and a browser navigation still gets the
  page.
- Federated tracing header (PRs #54, #58): no machine. `GraphQL` attaches
  `FederatedTracingRequest::Ftv1` before the context hook (so the hook sees
  it and may replace it) when the server has federated tracing on and the
  first `apollo-federation-include-trace` value, trimmed, is `ftv1`; other
  values, or `ftv1` in a later repeated header, attach nothing. SSE
  requests go through the same service (the server sends no inline trace
  for streamed responses). `GraphQLRequest` parses the same header during
  extraction (exposed via `GraphQLRequest::federated_trace` for `into_parts`
  callers) and `GraphQLRequest::execute` attaches it when the server has
  federated tracing on; WebSocket attaches nothing, and
  `federated_tracing_request(&headers)` remains available for handlers that do
  not use `GraphQLRequest::execute`. Checked by reading; `tests/ftv1.rs`
  covers both the service and extractor paths.
- [`Negotiation.tla`](Negotiation.tla) is the decision table for the
  response media type (`lifecycle::negotiate`, also behind
  `ResponseFormat::negotiate`): one scan of every `Accept` header gives each
  type the quality of its most specific matching range (RFC 9110 §12.5.1),
  then `decide` picks the page, `application/graphql-response+json`,
  `application/json`, an event stream (feature `sse`), a `multipart/mixed`
  response (incremental delivery) or `406`. Rows: each of `application/graphql-response+json`,
  `application/json`, `application/*`, `*/*` and `text/html` unlisted or
  listed with one of three qualities, `text/event-stream` and
  `multipart/mixed` likewise, an unrelated range or not, whether the page
  may be served, whether event streams are on and whether multipart
  responses are on. It checks that the choice is acceptable and the
  highest priority, that the page is only served when `text/html` ranks at
  least as high as both GraphQL types, that `406` is sent exactly when
  nothing supported is acceptable, that no `Accept` means `application/json`,
  and that an exact range overrides a wildcard (`*/*, application/json;q=0`
  does not accept JSON). An event stream is only chosen from an exact
  `text/event-stream` range (`StreamOnlyWhenListed`: `*/*` never opens a
  stream, so clients that do not ask for one are unaffected), and wins a
  tie with the GraphQL types and with `multipart/mixed`. Multipart is the
  same (`MultipartOnlyWhenListed`): only an exact `multipart/mixed` range,
  so `*/*` clients get the merged result of a query with `@defer` /
  `@stream` in one JSON response; it wins a tie with the GraphQL types
  (clients such as Apollo Client send
  `multipart/mixed;deferSpec=20220824, application/json`). Pinned by
  `lifecycle::tests::negotiation_agrees_with_the_model`, which builds a real
  header for each of the 262,144 rows (in two orders) and runs it through
  `negotiate`; header syntax the model abstracts (several headers, case,
  parameters, charsets, malformed ranges and q-values) is
  `lifecycle::tests::negotiation_parses_headers`.
- [`asis/HttpRequestAsIs.tla`](asis/HttpRequestAsIs.tla) and
  [`asis/NegotiationAsIs.tla`](asis/NegotiationAsIs.tla) model the code
  before the lifecycle was made explicit (early returns in `handle`, a
  separate `graphiql::wants_page` scan of `Accept` and of the raw query
  string, `with_format` on rejections, `ResponseFormat::status_for`), kept
  as evidence. They report:
  - `RequestErrorIsNot2xx` (H-1): under `application/json` (and without
    `Accept`) a request error — unparsable or invalid document, unknown
    operation, variables that fail coercion — was `200 OK`.
  - `Non2xxIsGraphQLResponseJson` (H-2): a legacy client's rejections
    (`400`, `405`, `413`, `415`) and request errors were labelled
    `application/json`.
  - `PageRespectsAccept` / `ChoiceIsHighest` (H-3): the `GraphiQL` page was
    served to any GET without `query` listing `text/html` with q > 0, also
    when a GraphQL type had a higher q (`application/json, text/html;q=0.5`).
  - `PageOnlyWithoutQuery` (H-4): the page check looked for a literal
    `query` key while the parameters are percent-decoded, so `?%71uery=…`
    with `Accept: text/html, application/json` got the page instead of the
    result.
  - `HeadIsServed` (H-5): HEAD was refused with `405` and
    `Allow: GET, POST`.

  All five are reproduced by `tests/implicit_states.rs` (H-3 and H-4 under
  the `graphiql` feature). `asis/NegotiationAsIs.tla` also reports
  `ProbeHtmlLoses` unreachable: before the fix the page never lost to a
  preferred GraphQL type.
- [`SseResponse.tla`](SseResponse.tla) models one event stream body
  (`src/sse.rs`) after `Reply::EventStream`: `sse::Stage` `Opening` →
  `Streaming` → `Done`, or `Aborted` when the client disconnects and the
  body is dropped, moved only by `sse::transition`. Each poll writes one of
  the opening comment, a `next`, a keep-alive comment or `complete`. It
  checks `CompleteIsLast` (at most one `complete`, nothing after it),
  `NextNeedsOpen`, `DoneIsComplete`, `AbortDropsSource` (the response
  stream, and the source, are gone once aborted), `PullsBounded` (the
  source is pulled only as the body is polled: no buffering) and
  `NeverBoth`, and `ShutdownEnds` (temporal: once the `Shutdown` given to
  `GraphQL::shutdown` is triggered, a polled body ends with `complete` even
  if its source never ends; `sse::Event::Shutdown` is checked before the
  response stream). Pinned by
  `sse::tests::transition_agrees_with_the_model_on_every_pair` (4 × 6
  pairs, 8 defined); `tests/sse.rs` checks the bytes.
- [`asis/SseResponseAsIs.tla`](asis/SseResponseAsIs.tla): the body as PR
  #36 wrote it, without a shutdown signal. `ShutdownEnds` fails (S-1): a
  subscription's stream never ends by itself, and `axum::serve`'s graceful
  shutdown waits for in-flight responses, so it waited forever.
  Reproduced by `tests/sse.rs`
  `loopback::graceful_shutdown_finishes_with_an_open_stream` and
  `examples/subgraph/tests/streaming.rs`
  `shutdown_ends_open_event_streams` (which timed out after 10 s before
  the fix).
- [`MultipartBody.tla`](MultipartBody.tla) models one `multipart/mixed`
  incremental delivery body (`src/multipart.rs`) after `Reply::Multipart`:
  `multipart::Stage` `Streaming` → `Done` (close delimiter written) or `Aborted`
  (the client went away), moved only by `multipart::transition`, pinned on all
  3 × 4 pairs by `multipart::tests::transition_table_is_pinned`. The
  response stream yields the initial payload, subsequent payloads, the last
  one (`hasNext: false`), may stay pending for ever (an endless `@stream`)
  or panic; the client may disconnect at any point. It checks
  `CloseIsLast`, `DoneIsClosed`, `NeverBoth`, `EndDropsStream` (pending
  deferred and streamed work is dropped with the body), `PullsBounded` (one
  pull per poll: nothing buffered ahead of hyper), `NothingAfterLast`,
  `FirstIsInitial`, and `ShutdownEnds` (temporal: once the `Shutdown` is
  triggered, a polled body ends). Since PR #43 it also models the part
  buffer of PR #42 (`part_into`): each part is split off the body's
  `BytesMut` as a frame sharing its allocation (a slab), the consumer may
  keep any frame for as long as it likes, and a part that does not fit
  rewinds the slab (`try_reclaim`, only when no frame of it is kept) or
  takes a new slab (4 KiB once two parts were sent), before it is written
  and again if it grows while it is written. `FramesIntact` checks that a
  kept frame is never rewritten and `EndReleasesBuffer` that a finished or
  aborted body holds no slab; the close delimiter stays a static frame,
  written once (`CloseIsLast`). The buffer rows are pinned by
  `multipart::tests::part_buffer_rows` (a rewind reuses the slab, a kept
  frame forces a new one, parts fill a slab's spare capacity, kept frames
  keep their bytes), and `tests/multipart_slabs.rs` compares whole bodies
  byte for byte whatever the consumer keeps.
  [`MultipartBodyNoRefCheck.cfg`](MultipartBodyNoRefCheck.cfg) is a rewind
  that ignores kept frames (not writable in safe Rust): it violates
  `FramesIntact`, so the invariant can fail. 78,521 distinct states with
  `MaxParts = 3` (62 before the buffer), all 9 probes reached. The framing
  is checked against the RFC text (see the module docs of
  `src/multipart.rs`, which quote it).
- [`ExtractorResponse.tla`](ExtractorResponse.tla) (`ExtractorResponse.cfg`,
  `Fixed = TRUE`) models `GraphQLRequest` (`src/extract.rs`) and
  `GraphQLResponse` (`src/response.rs`) across handler mutations
  (`request_mut`, `into_parts`, mutating `pub GraphQLResponse.response` /
  `.format`, and re-wrapping via `GraphQLResponse::new`), complementing
  `HttpRequest.tla`:
  - `GraphQLRequest` carries an explicit `ExtractStage` (`Post`,
    `SafeDecoded`, `SafePendingCheck`) instead of `get_check_pending: bool`,
    so `execute` and `into_parts` both re-apply `MethodKind::Safe.restrict`
    even after `request_mut()` replaces or widens the request (matching
    `GraphQL::respond` after the context hook in `src/service.rs`). Pinned
    by `extract::tests::extract_stage_from_decoded_is_pinned` and
    `extract::tests::extract_stage_execute_step_is_pinned`.
  - `GraphQLResponse` has no private `refused: Option<Failure>` shadow field;
    early decode-time refusals in `GraphQLRequest::execute` construct the
    `Response` with `OPERATION_NOT_ALLOWED_CODE` (`mutation_over_get_response`),
    so `reply()`, `status()`, `content_format()`, and `IntoResponse` always
    derive from the single source of truth `(&self.response, self.format)`.
    Also models `Outcome::Timeout` (`504 Gateway Timeout`) and custom
    `ResponseHeaders` / `protect_cache_control` (`response.rs`):
    transport-owned headers (`Content-Type`, `Allow`, `Content-Length`,
    `Content-Encoding`, `Transfer-Encoding`) are always protected, while
    `Cache-Control` is protected when `reply.cache_control().is_some()`
    (`apqRetry`, `notInList`) and custom `Cache-Control` propagates otherwise
    (except canonical `405` refusals). Pinned by
    `response::tests::response_reply_table_matches_model`.
  - Checked (13,448 distinct states, depth 6, all 16 probes reached):
    `NoMutationOverSafeMethod`, `SafePartsRestricted`,
    `StatusMatchesResponse`, `TwoTrackParity`, `RewrapPreservesStatus`,
    `DataIs2xx`, `RequestErrorIs400`, `TimeoutIs504`, `AllowIff405`,
    `RefusedBodyMatchesStatus`, `TransportHeadersProtected`,
    `PersistedCacheControlProtected`,
    `CustomCacheControlHonoredWhenUnprotected`, `NoStaleRefusedField`.
- [`RequestTimeout.tla`](RequestTimeout.tla) (`RequestTimeout.cfg`,
  `Fixed = TRUE`, 3,633 distinct states, depth 5, all 16 probes reached)
  models HTTP request timeout budget propagation across `prepare_request`,
  POST body reads, sync/async context hooks (including replacing, tightening,
  or loosening `Request`), delivery-specific execution timeouts (`single`,
  `sse` — including live SSE subscription per-event `event_timeout` after
  `artemis-core` strips setup `deadline` — and `multipart`), and
  `GraphQL::on_response` (`src/service.rs`, `src/lifecycle.rs`). Checks
  `EndpointTimeoutNeverDropped`, `SharedDeadlineNeverReset`,
  `LifecycleReplyMatchesHttp`, `PreExecutionTimeoutNeverStreamed`,
  `ContextTimeoutIs504Gql`, `SseExecutionTimeoutStreams`,
  `OnResponseOnlyOnSingleExecutedHttp`, `HookTightenHonored`,
  `HookNeverLoosensServerTimeoutForSseEvents`,
  `HookTightenHonoredForSseEvents`, and `Finishes`. Pinned by
  `lifecycle::tests::timeout_budget_clamp_agrees_with_the_model` (all 360
  combinations of `endpoint × server × budget_deadline × req_deadline ×
  req_timeout`).
  - [`asis/SseTimeoutBudgetAsIs.tla`](asis/SseTimeoutBudgetAsIs.tla)
    (`asis/SseTimeoutBudgetAsIs.cfg`, 3,009 distinct states, depth 5, all 6
    probes reached) models the code after PR #163 and before `clamp_request_budget`
    in `src/lifecycle.rs`: `apply_request_budget` clamped `request.deadline`
    against `budget.deadline` (so `SetupBoundedByConfiguredBudget` held for
    single queries, multipart, and SSE setup), but clamped `request.timeout`
    ONLY when `GraphQL::timeout` was `Some`, skipping the clamp when the budget
    was inherited from `Server::timeout()`. It reports:
    - `HookNeverLoosensServerTimeoutForSseEvents` (T-4, 3 steps): when
      `Server::timeout` is configured without `GraphQL::timeout` and a sync or
      async context hook calls `req.timeout(longer)`, `artemis-core` strips
      setup `deadline` after `CreateSourceEventStream` and executes each live
      SSE subscription event with `event_timeout = exec.timeout =
      request.timeout.or(server.timeout)`, silently loosening `Server::timeout`.
      Reproduced by `tests/http/timeout.rs`
      `sse_subscription_event_cannot_loosen_server_timeout_in_context_hook`.
      Fixed by explicit `TimeoutPolicy::effective_timeout` and
      `clamp_request_budget` in `src/lifecycle.rs`, clamping `request.timeout`
      against `config.timeout.or(server.timeout())` as well as `request.deadline`
      against `budget.deadline`.
  - [`asis/RequestTimeoutAsIs.cfg`](asis/RequestTimeoutAsIs.cfg)
    (`Fixed = FALSE`) models the code before `finish_context` re-applied the
    request budget and before `Event::ContextTimedOut` / `Reply::ContextTimeout`
    existed. It reports:
    - `EndpointTimeoutNeverDropped` (T-1, 3 steps): a sync or async context
      hook returning `Ok(Request::new(...))` silently dropped `GraphQL::timeout`
      when `Server::timeout` was `None`. Reproduced by `tests/http/timeout.rs`
      `context_hook_replacing_request_preserves_endpoint_timeout`.
    - `SharedDeadlineNeverReset` (T-2, 3–4 steps): replacing `Request` in a
      context hook dropped `budget.deadline`, resetting `Server::timeout` from
      scratch instead of sharing the deadline across body read + context hook +
      execution (or letting a hook loosen `GraphQL::timeout`). Reproduced by
      `tests/http/timeout.rs`
      `async_context_hook_replacing_request_preserves_shared_server_deadline`
      and `context_hook_can_tighten_but_not_loosen_endpoint_timeout`.
    - `LifecycleReplyMatchesHttp` (T-3, 3 steps): an async context hook timeout
      fabricated `Err(timeout_http_response())` and fed `Event::Context(false)`
      into `lifecycle::transition`, recording terminal `Reply::Hook` while
      emitting a transport `504 application/graphql-response+json` bypassing the
      transition table. Fixed by explicit `ContextResult::{Ok, Rejected, TimedOut}`,
      `Event::ContextTimedOut`, `Reply::ContextTimeout`, and `apply_request_budget`
      in `finish_context`.
- [`ResponseBuf.tla`](ResponseBuf.tla) (`ResponseBuf.cfg`, `Fixed = TRUE`,
  89 distinct states at `MaxCalls = 2`, 133 at `MaxCalls = 3`, depth 11, all 6
  probes reached) models the thread-local `RESPONSE_BUF: RefCell<Option<BytesMut>>`
  slab in `encode_response_bytes` (`src/response.rs`) across small-slab,
  oversized-growth, chunk-0/chunk-1 overflow, re-entrant fallback, and caught
  mid-serialization panics. Checks `NoCorruptedOutput`, `IdleSlabIsEmpty`,
  `IdleSlabBounded`, and `BorrowedIffWriting`.
  - [`asis/ResponseBufAsIs.cfg`](asis/ResponseBufAsIs.cfg) (`Fixed = FALSE`)
    models `encode_response_bytes` before `SlabGuard`. It reports
    `IdleSlabIsEmpty` (4 steps), `IdleSlabBounded` (5 steps), and
    `NoCorruptedOutput` (7 steps): a panic inside `write_json_bytes` (e.g., a
    user `TypedObject::to_value_object()` panicking after `JsonSink` flushed
    chunk 0) unwound `RefMut` without clearing `RESPONSE_BUF` or dropping
    oversized capacity, prepending partial JSON garbage onto every subsequent
    response encoded on that worker thread. Reproduced by
    `tests/http/implicit_states.rs`
    `response_buf::b1_caught_serialization_panic_does_not_corrupt_next_response`
    and pinned by `response::tests::response_buf_slab_guard_cleans_up_after_panic`.
    Fixed by an explicit RAII `SlabGuard` whose `Drop` unconditionally calls
    `buf.clear()` and drops allocations exceeding `RESPONSE_SLAB_MAX_RETAIN`.
- [`WsFrameBuf.tla`](WsFrameBuf.tla) (`WsFrameBuf.cfg`, 411 distinct states at
  `MaxFrames = 2`, 863 at `MaxFrames = 3`, depth 11 / 13, all 12 probes
  reached) models the explicit [`FrameBuf`](../src/frame_buf.rs) framing slab
  buffer state machine (`Stage::{Empty, Ready, Writing, Released}`,
  `Event::{BeginWrite, Commit, Abort, Rewind, Release}`,
  `frame_buf::transition`) shared by WebSocket (`Connection::frame_buf`,
  `OperationFrames::{next_into, complete_into}`), SSE (`EventStreamBody`), and
  `multipart/mixed` (`MultipartBody`). Checks `NoCorruptedFrame`,
  `IdleBufIsEmpty`, `IdleSlabBounded`, `HintBounded`, `SlabCapBounded`,
  `TeardownReleasesBuf`, `SerPanicContained`, `ReserveChecksSpareCap`, and
  `StageMatchesBuffer`. Pinned exhaustively on all 4 × 7 `(Stage, Event)` pairs
  by `frame_buf::tests::transition_table_agrees_with_model_on_every_pair`.
  Mutating `SerializePanic` to omit `buf.clear()` immediately violates
  `IdleBufIsEmpty` and `NoCorruptedFrame`.
  - [`asis/WsFrameBufAsIs.tla`](asis/WsFrameBufAsIs.tla)
    (`asis/WsFrameBufAsIs.cfg`, 236 distinct states, depth 10) models the
    framing slab buffers before `FrameBuf`. It violates all 8 safety
    invariants:
    - `NoCorruptedFrame` / `IdleBufIsEmpty` (5 / 3 steps, WS): `poll_op_inner`
      called `frames.next_into` inside `poll_op_parts`'s `catch_unwind`; a
      panic in `write_json_bytes` (e.g. a user `TypedObject::to_value_object()`)
      unwound after writing `{"id":"<op1>","type":"next","payload":` and chunks
      into `frame_buf`, leaving `frame_buf.len() > 0` while keeping the
      connection open, so the next surviving operation's `next_into` /
      `complete_into` prepended `<op1>`'s partial JSON onto `<op2>`'s frame.
      Reproduced by `tests/ws/inline.rs`
      `a_serialization_panic_in_one_op_does_not_corrupt_the_next_op_frame`.
    - `HintBounded`, `SlabCapBounded`, `IdleSlabBounded`,
      `TeardownReleasesBuf`, `ReserveChecksSpareCap`: `frame_hint` and WS
      `frame_slab_cap` grew monotonically without bound, oversized slabs were
      retained, WS `teardown_state` never released `frame_buf`, and
      `reserve_slab` / `part_into` checked total `buf.capacity() >= needed`
      instead of spare capacity. Reproduced by
      `ws::message::tests::oversized_frame_does_not_pin_unbounded_hint_or_slab`,
      `ws::connection::tests::teardown_state_releases_frame_buf`,
      `sse::tests::next_event_into_bounds_oversized_hint_and_cleans_up_on_panic`,
      `multipart::tests::part_into_bounds_oversized_hint_and_cleans_up_on_panic`,
      and `frame_buf::tests::*`.
    - `SerPanicContained` (3 steps, SSE & Multipart): `next_event_into` and
      `part_into` ran `write_json_bytes` outside `catch_unwind` and without an
      unwind guard, so serialization panics escaped `poll_frame` instead of
      matching `poll_response` / `poll_payload` by cleaning `buf`, emitting a
      terminal `Internal server error` frame, and ending cleanly. Reproduced by
      `tests/sse.rs` `a_serialization_panic_ends_the_event_stream_cleanly` and
      `tests/http/multipart_slabs.rs`
      `a_serialization_panic_ends_multipart_cleanly`.
    Fixed by unifying the framing slab lifecycle into `src/frame_buf.rs`
    (`FrameBuf`, `FrameWriteGuard` RAII cleanup, 64 KiB `FRAME_SLAB_MAX_RETAIN`
    cap on hints/slabs, one-shot overflow for upfront oversized frames,
    spare-capacity checks, `release()` on teardown, and `catch_unwind` in
    `EventStreamBody::encode_next` / `MultipartBody::encode_part`).
- [`asis/ExtractorResponseAsIs.cfg`](asis/ExtractorResponseAsIs.cfg)
  (`Fixed = FALSE`, 5,216 distinct states, depth 6) models the code before
  those two machines were made explicit. It reports:
  - `StatusMatchesResponse` and `RefusedBodyMatchesStatus` (R-1): mutating
    `pub GraphQLResponse.response` on an early GET persisted-mutation refusal
    left the private `refused: Some(Failure::MutationOverGet)` field stale,
    emitting HTTP `405` + `Allow: POST` while serializing the mutated
    `{"data":...}` or plain error body. Reproduced by
    `tests/implicit_states.rs`
    `extractor_response::r1_mutating_refused_response_updates_status_and_headers`.
  - `TwoTrackParity` and `RewrapPreservesStatus` (R-2): early refusal in
    `GraphQLRequest::execute` omitted `OPERATION_NOT_ALLOWED_CODE` while late
    server refusal carried it, so `GraphQLResponse::new(resp.response, resp.format)`
    silently downgraded an early `405` refusal to `400` without `Allow: POST`.
    Reproduced by `tests/implicit_states.rs`
    `extractor_response::r2_rewrapping_early_and_late_refusals_preserves_405_and_matches`.
  - `NoMutationOverSafeMethod` and `SafePartsRestricted` (E-1, E-2, E-3):
    `get_check_pending: bool` collapsed `Post` and inline-checked `Safe` GET
    into `false` and discarded `MethodKind::Safe`, so replacing `*req.request_mut() = Request::new(...)`
    before `execute()` (on an inline GET or a persisted GET with an opaque
    resolver) or `into_parts()` let a GET execute a mutation (`200 OK`).
    Reproduced by `tests/get_mutation_guard.rs`
    `request_mut_replacement_keeps_the_get_mutation_restriction`.
- [`asis/MultipartBodyAsIs.cfg`](asis/MultipartBodyAsIs.cfg)
  (`Fixes = FALSE`): the body as PR #39 wrote it — and also the crate when
  compiled with `--no-default-features` or `--no-default-features --features ws`
  while `Shutdown`, `GraphQL::shutdown`, and `MultipartBody.shutdown` were
  gated on `#[cfg(feature = "sse")]` (feature-gate drift). `ShutdownEnds`
  fails (T-1): a multipart response whose deferred or streamed work never
  finishes kept `axum::serve`'s graceful shutdown waiting, as SSE did before
  PR #37. Reproduced by `tests/incremental.rs`
  `multipart::shutdown_closes_an_open_multipart_response` (now unconditional,
  running under `--no-default-features` and `--features ws` too). Fixed:
  `Shutdown`, `GraphQL::shutdown`, and `MultipartBody`'s shutdown polling
  are unconditional across all feature combinations (`multipart::Event::Shutdown`,
  `Streaming --Shutdown--> Done` writing the close delimiter).
- The `Accept` decision for incremental delivery was re-derived from the
  code for this pass, independently of `Negotiation.tla`'s table: only an
  exact `multipart/mixed` range selects multipart (`*/*` never does); in a
  tie an event stream wins over multipart, which wins over the GraphQL
  types, in any header order; a subscription with a multipart `Accept` is
  `400`; the RFC defines no `Accept` parameter (`deferSpec=20220824` is
  Apollo Client's and is ignored). It agrees with the model; nothing
  changed. Incremental payloads over SSE (`next` events) and
  `graphql-transport-ws` (`next` messages) reuse those transports'
  lifecycles unchanged: their models (`SseResponse.tla`, `WsConnection.tla`,
  `WsDriver.tla`) treat a payload like any response and were rerun.
- [`WsConnection.tla`](WsConnection.tla) models one `graphql-transport-ws`
  connection (`src/ws/connection.rs`) and its operations, driven by
  `ws::lifecycle::transition` (`Phase` × `Event`) and `op_transition`
  (`OpStage` × `OpEvent`). The connection is one task that owns and polls
  every active operation's stream directly only once the socket is ready
  (no per-operation task or frame queue): removing an operation on a
  client's `complete` or on close drops its stream synchronously, so zero
  frames are buffered ahead per operation and no frame of a cancelled
  operation can be sent. The client may send anything at any time, active
  operations may be polled in any order, timers fire and the peer may
  vanish. It checks `NoFrameAfterCancel` (graphql-ws PROTOCOL.md
  "Complete": once the server handled the client's `complete`, no frame of
  that operation is written), `NoFrameAfterLast`, `OpsOnlyWhenReady`
  (4401), `ClosingReleasesAll`, `NextOnlyAfterAck`, `CancelledStaysDead`
  and `CloseCodeMatches`; 14 probes reach every close code (including `4406`
  via `Event::SubprotocolNotAcceptable`), cancelling a streaming operation,
  answering a peer close frame (`PeerCloseFrame`, `ProbeAnswering`), and id
  reuse after complete. Pinned by `ws::lifecycle::tests` (15 × 21 connection
  pairs, 200 defined; 4 × 5 operation pairs, 10 defined); `tests/ws.rs` and
  `tests/ws_loopback.rs` run the protocol.
- [`WsDriver.tla`](WsDriver.tla) is an independent model of the same
  connection one level down, written from `connection.rs` rather than from
  the tables: the state `WsConnection.tla` abstracts to "the socket takes a
  frame or not". Variables: the control queue (`pong`s, the ack, keep-alive
  `ping`s) and the read gate on its length (`CONTROL_LIMIT`, 2 in the
  model), a sink that is ready or blocked (the client stops and starts
  reading at will), what was handed to the socket and whether it was
  flushed, the close frame axum's WebSocket (tungstenite) queues *by
  itself* when it reads the peer's close frame and only sends on a flush,
  the init timer, the async init hook, the keep-alive interval, the close
  timeout, a vanished peer (end of stream, failing writes), and one
  operation polled directly when the sink is ready. It checks `CloseOnce`
  (one close frame of ours, nothing after it), `ControlBounded` (the
  control queue never exceeds `CONTROL_LIMIT` + the ack + one keep-alive
  `ping`, whatever the client does), `StateConsistent` (the unified
  `ConnState` / `CloseFrameState` invariant: close frames exist only in
  `Closing`, hooks in `Initialising`, init timers in `AwaitingInit`,
  keep-alive / `ping_unsent` / active operations in `Ready`),
  `PeerCloseAnswered` (RFC 6455 §5.5.1:
  "If an endpoint receives a Close frame and did not previously send a
  Close frame, the endpoint MUST send a Close frame in response"), and two
  temporal properties under fairness for timers and the socket (and strong
  fairness for writes to a client that reads infinitely often):
  `ClosingEnds` (closing or answering always ends: the close timeout) and
  `ReadsResume` (reading, stopped on a full control queue, resumes once
  the client reads again, so the read gate cannot deadlock a client that
  reads). Seven probes reach an answered close, our close flushed, the
  read gate closed, a keep-alive tick while a ping is unsent, the close
  timeout giving up, a client `complete` honoured while the sink is blocked
  (reading never stops on operations), and an operation that ran to its
  end.
- [`asis/WsDriverAsIs.tla`](asis/WsDriverAsIs.tla): `WsDriver.tla` for the
  driver as PR #36 wrote it. It reports:
  - `PeerCloseAnswered` (W-1, 3 steps: the client sends a close frame, the
    server reads it): `Event::PeerClosed` released the socket at once, so
    the reply tungstenite had queued was never flushed. A client saw no
    close frame (`tokio-tungstenite`: `ResetWithoutClosingHandshake`; a
    browser: an unclean close, `1006`). Reproduced by
    `tests/ws_loopback.rs` `a_client_close_frame_is_answered`.
  - `ControlBounded` (W-2): every keep-alive tick queued a `ping`, also
    while the previous one was unsent, so a client that stopped reading
    grew the queue by one `ping` per interval, without bound (100 queued
    after 100 one-second intervals). Reproduced by `tests/ws.rs`
    `keep_alive_queues_one_ping_for_a_client_that_does_not_read`.
- [`WsDriverPoll.tla`](WsDriverPoll.tla) (`WsDriverPoll.cfg`, `Fixed = TRUE`)
  models `Connection::poll_conn`, `poll_signals`, `poll_write`, and
  `should_self_wake` (`src/ws/connection.rs`) one level below `WsDriver.tla`:
  the per-poll `BUDGET` loop (`Budget = 2` in the model for `BUDGET`'s 64),
  Tokio's waker/timer registration (each `Sleep`, `Interval`, and async
  `HookFuture` can fire only after `poll_signals` has polled it at least
  once), task scheduling (`taskWoken`, `readWait`, `writeWait`), the
  unified `ConnState` / `CloseFrameState` (`StateConsistent`), and a peer
  that may stop reading permanently (deliberately no `WF(StartReading)`).
  It checks `CloseOnce`, `ControlBounded`, `StateConsistent`,
  `ParkedInitTimerArmed`, `ParkedHookArmed`, `ParkedKeepAliveArmed`,
  `ParkedCloseTimerArmed`, and the temporal properties `ClosingEnds`,
  `HookStarts`, and `KeepAliveArmed`; all 5 probes (`ProbeAnswered`,
  `ProbeCloseOut`, `ProbeClosedByTimeout`, `ProbeReadySync`,
  `ProbeReadyAsync`) are reached (81,840 distinct states, depth 41).
  `should_self_wake` is pinned on all `Phase × control_len × readable ×
  needs_flush` combinations by
  `ws::connection::tests::should_self_wake_matches_driver_model`.
- [`asis/WsDriverBudgetAsIs.cfg`](asis/WsDriverBudgetAsIs.cfg)
  (`Fixed = FALSE`): `WsDriverPoll.tla` for the driver before `ConnState`
  was unified and before `poll_signals` ran in DAG order / after the budget
  loop. It reports `ParkedCloseTimerArmed`, `ParkedHookArmed`,
  `ParkedKeepAliveArmed`, and the temporal `ClosingEnds` (37,465 distinct
  states, depth 21):
  - W-3 (`ClosingEnds` / `ParkedCloseTimerArmed`): when `budget` hits 0 on
    entering `Answering` (e.g. 63 benign frames + `Message::Close`) or
    entering/writing in `Closing` (e.g. 62 benign frames + invalid message ->
    close frame written at budget 1 -> 0, or 63 benign frames + invalid with
    prior `needs_flush == true`) while `poll_flush` returns `Poll::Pending`,
    `CloseState.timer` was never polled (never registered in Tokio's timer
    wheel) and `!needs_flush || read_pending` skipped self-waking — the
    connection hung forever instead of timing out after `CLOSE_TIMEOUT` (5 s).
    Reproduced by `tests/ws.rs`
    `budget_and_signals::answering_close_timeout_fires_at_budget_zero_with_pending_flush`
    and
    `budget_and_signals::closing_close_timeout_fires_at_budget_zero_with_pending_flush`.
  - W-4 (`ParkedHookArmed` / `HookStarts`): when `budget` hits 0 after
    reading `connection_init` with an async init hook while `needs_flush == true`
    and `read_pending == false` (either `wake.readable == false` after
    draining the read buffer or `control.len() >= CONTROL_LIMIT`), the async
    `HookFuture` was never polled while flush remained backpressured; and
    even if polled once, a mutually-exclusive `match` in `poll_signals`
    left a rejecting hook's new `Closing` timer unpolled. Reproduced by
    `tests/ws.rs`
    `budget_and_signals::async_init_hook_runs_at_budget_zero_with_pending_flush`.
  - W-5 (`ParkedKeepAliveArmed` / `KeepAliveArmed`): when `budget` hits 0
    after sync `connection_init` + writing `connection_ack` while
    `needs_flush == true` and `read_pending == false`, the newly created
    `keep_alive` `Interval` was never polled/armed. Reproduced by
    `tests/ws.rs`
    `budget_and_signals::keep_alive_is_armed_at_budget_zero_with_pending_flush`.
  Fixed by unifying `phase`, `phase_state`, `CloseState`, `parts`, `data`,
  `ops`, `keep_alive`, and `ping_unsent` into `ConnState` (`phase()` derived,
  `CloseFrameState::Queued | Flushing`, non-optional per-phase timers/hooks,
  `Event::SubprotocolNotAcceptable` in `lifecycle::transition`), polling
  signals in strict phase-DAG order in `poll_signals`, and calling
  `poll_signals(cx)` once after exiting `while budget > 0` before checking
  `Phase::Closed` and `should_self_wake`.

- [`WsOpTable.tla`](WsOpTable.tla) is an independent model of how PR #38's
  connection task finds and polls its operations, written from
  `connection.rs` after PR #38 replaced the task per operation with inline
  polling (the two models above abstract this to "poll any active
  operation" and "one operation"). Variables: `OpTable` (`Empty` /
  `One` / `Many`), `MultiOps`' slots, LIFO free list, `active`, the lazy
  `id -> slot` index (threshold 2 in the model for `ID_INDEX_THRESHOLD`'s
  8) and `local_ready`; each `OpWaker` (its slot, `queued`); `ConnWake`'s
  `ready_ops`, `has_ready` and `readable`; the waker each operation's
  stream registered last; the socket's read and write registrations; the
  task (running, parked, woken) one step per line where another thread
  can interleave (`push_ready`'s two halves against `drain_ready`'s swap
  and append). Sources become ready at any time and wake whatever was
  registered; a dropped stream may leave its waker registered elsewhere
  and fire it later (a stale waker naming a freed, possibly reused slot:
  the ABA case); the client sends `subscribe` / `complete` at any time and
  stalls. Invariants: `Accounting` (the table's count is the live
  operations and never above `max_operations`), `FreeListExact`,
  `IndexConsistent` (also after shrinking below the threshold, and gone on
  the collapse to one), `QueuedHasEntry` (a waker marked `queued` has an
  entry naming its slot, else its wake-ups would be swallowed),
  `NoFrameFromDropped`, `QueueBounded`, `PanicIsolated`. Temporal, under
  fairness for the task, the runtime, the wakers' second halves and the
  socket (`WsOpTableLiveness.cfg`): `Delivered` (a ready operation's frame
  is sent once the client reads: no lost wake-up, and no starvation by an
  always-ready operation) and `ReadNoticed` (a client message is read
  even while the connection is parked: the read gate never swallows the
  socket's wake). Ten probes (`WsOpTableProbes.cfg`, one run each) reach
  the index built, shrinking with it, a reused slot, collapse to one and
  growing again, a stale waker firing, a stale and a duplicate queue
  entry, parking on a blocked socket, a refusal at the limit and a close.
  Mutating the model so a slot is not un-`queued` before its poll makes
  `Delivered` fail, so the property has teeth. Pinned by
  `ws::connection::tests::op_table_walk_keeps_the_model_invariants` (the
  invariants on the real types along a 200,000-step walk that crosses the
  real threshold of 8 both ways).
  - `asis/WsOpTableAsIs.cfg` (the code as PR #38 left it): `PanicIsolated`
    (P-1, 7 steps: subscribe `a`, subscribe `b` whose source panics in
    `Drop`, subscribe `a` again, so `4409` cancels both): the drop unwound
    through the connection task. The task died without a close frame and
    dropped every other operation; two such sources in one `clear`
    aborted the process (a panic during unwinding). With a task per
    operation (PR #36) tokio's cancellation contained it. Reproduced by
    `tests/ws_inline.rs` `a_source_panicking_in_drop_on_complete_leaves_the_connection_serving`
    and `a_source_panicking_in_drop_on_close_still_gets_the_close_frame`,
    and `ws::connection::tests::dropping_operations_contains_panicking_sources`.
  - `WsOpTableSharedWaker.cfg`: the same connection over a socket that
    keeps one waker for both directions: `ReadNoticed` fails (once a
    blocked write replaced the read registration, `readable` is never set
    again and the client's `complete`, `ping` or close is never read). Not
    a bug of axum's WebSocket (tokio-tungstenite `compat.rs` `set_waker`
    keeps the read waker across writes); a precondition, now documented on
    `GraphQLWs::serve`.
- [`ShutdownWait.tla`](ShutdownWait.tla) models `ShutdownWait::poll` one
  line per step against `Shutdown::trigger`'s two steps and tokio's
  `Notify` (`notify_waiters` bumps a counter a new `Notified` snapshots,
  and wakes the registered waiters); the runtime may poll spuriously or
  with a new waker. `ReadyOnlyAfterTrigger` and the temporal `Noticed`
  (triggered leads to ready, without relying on spurious polls) hold, and
  five probes reach the fast path, the notified path, a trigger inside the
  check-then-register window, parking registered and re-registering after
  a waker change. With the double check and the counter snapshot removed,
  `Noticed` fails.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by
`npx`.

```bash
cd crates/artemis-axum/spec
npx --yes tla@0.0.11 HttpRequest.tla | grep -E "violated|distinct states found"   # rules: none
for p in $(grep -o "Probe[A-Za-z0-9]*" HttpRequestProbes.cfg | grep -v '^Probes$' | sort -u); do  # each: 1
  printf '%s ' $p; npx --yes tla@0.0.11 -config HttpRequestProbes.cfg -inv $p HttpRequest.tla | grep -c "is violated"
done
for inv in NoMutationOverSafeMethod EmptyQueryIsRequestError NotSupportedOnlyForIdentifiers; do
  npx --yes tla@0.0.11 -config "$PWD/asis/HttpRequestPersistedAsIs.cfg" -inv $inv HttpRequest.tla | grep "is violated"
done
npx --yes tla@0.0.11 -config "$PWD/HttpRequestOpenEnv.cfg" HttpRequest.tla | grep -E "violated|distinct states found"  # none
for p in ProbeLateRefusal ProbeLateRefusalExtractor ProbeLateRefusalHead ProbeLateRefusalStream \
         ProbeLateRefusalMultipart ProbeLateRefusalCustom ProbeSubscriptionStreamsOverGet; do  # each: 1
  printf '%s ' $p; npx --yes tla@0.0.11 -config "$PWD/HttpRequestOpenEnv.cfg" -inv $p HttpRequest.tla | grep -c "is violated"
done
npx --yes tla@0.0.11 -config "$PWD/asis/HttpRequestOpenEnvAsIs.cfg" HttpRequest.tla | grep "is violated"  # O-1, O-2
npx --yes tla@0.0.11 -continue Negotiation.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue SseResponse.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue WsConnection.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue WsDriver.tla | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue WsDriverPoll.tla | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue -config "$PWD/asis/WsDriverBudgetAsIs.cfg" WsDriverPoll.tla | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue asis/WsDriverAsIs.tla | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue asis/SseResponseAsIs.tla | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue asis/HttpRequestAsIs.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue asis/NegotiationAsIs.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue MultipartBody.tla | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue -config "$PWD/asis/MultipartBodyAsIs.cfg" MultipartBody.tla \
  | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -config "$PWD/MultipartBodyNoRefCheck.cfg" MultipartBody.tla | grep "is violated"
npx --yes tla@0.0.11 -continue ExtractorResponse.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue -config "$PWD/asis/ExtractorResponseAsIs.cfg" ExtractorResponse.tla \
  | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue RequestTimeout.tla | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue -config "$PWD/asis/RequestTimeoutAsIs.cfg" RequestTimeout.tla \
  | grep "violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue ResponseBuf.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue -config "$PWD/asis/ResponseBufAsIs.cfg" ResponseBuf.tla \
  | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue WsFrameBuf.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue asis/WsFrameBufAsIs.tla | grep "is violated" | sort | uniq -c
npx --yes tla@0.0.11 -continue ShutdownWait.tla | grep "violated" | sort | uniq -c
# WsOpTable: rules (no violation), liveness (none), as-is (PanicIsolated),
# shared-waker socket (ReadNoticed), then each probe (each "is violated").
NODE_OPTIONS=--max-old-space-size=32000 npx --yes tla@0.0.11 WsOpTable.tla | grep -E "violated|distinct states found"
npx --yes tla@0.0.11 -config WsOpTableLiveness.cfg WsOpTable.tla | grep -E "violated|distinct states found"
npx --yes tla@0.0.11 -config asis/WsOpTableAsIs.cfg WsOpTable.tla | grep "violated"
npx --yes tla@0.0.11 -config WsOpTableSharedWaker.cfg WsOpTable.tla | grep "violated"
for p in ProbeIndexBuilt ProbeShrunkWithIndex ProbeSlotReused ProbeCollapsedAndRegrown \
         ProbeStaleFired ProbeStaleEntry ProbeDuplicateEntry ProbeParkedBlocked \
         ProbeRefusedAtLimit ProbeClosed; do
  npx --yes tla@0.0.11 -config WsOpTableProbes.cfg -inv $p WsOpTable.tla | grep "is violated"
done
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that outcome (all 35 in
`HttpRequestProbes.cfg`, one run each, all 10 in `Negotiation.cfg`, all 4 in `SseResponse.cfg`,
all 13 in `WsConnection.cfg`, all 7 in `WsDriver.cfg`, all 9 in
`MultipartBody.cfg`, all 16 in `ExtractorResponse.cfg`, all 16 in
`RequestTimeout.cfg`, all 6 in `ResponseBuf.cfg`, all 12 in `WsFrameBuf.cfg`). `MultipartBodyNoRefCheck.cfg`
is expected to list `FramesIntact`. The checker reports
only the first invariant a state violates, in `.cfg` order, so rules come
before probes there. Any other name is a bug in
the code or in the model; drop the `grep` to see its shortest
counterexample. A temporal violation prints `Temporal property ... was
violated`. The as-is models are expected to list `RequestErrorIsNot2xx`,
`Non2xxIsGraphQLResponseJson`, `PageRespectsAccept`,
`PageOnlyWithoutQuery`, `HeadIsServed` (`HttpRequestAsIs`) and
`ChoiceIsHighest`, `PageRespectsAccept` (`NegotiationAsIs`),
`PeerCloseAnswered`, `ControlBounded` (`WsDriverAsIs`),
`EndpointTimeoutNeverDropped`, `SharedDeadlineNeverReset`,
`LifecycleReplyMatchesHttp` (`RequestTimeoutAsIs`),
`HookNeverLoosensServerTimeoutForSseEvents` (`SseTimeoutBudgetAsIs`),
`IdleSlabIsEmpty`, `IdleSlabBounded`, `NoCorruptedOutput` (`ResponseBufAsIs`),
`NoCorruptedFrame`, `IdleBufIsEmpty`, `IdleSlabBounded`, `HintBounded`,
`SlabCapBounded`, `TeardownReleasesBuf`, `SerPanicContained`,
`ReserveChecksSpareCap` (`WsFrameBufAsIs`),
and the temporal
`ShutdownEnds` (`SseResponseAsIs`, and `MultipartBodyAsIs.cfg`). Distinct states: `HttpRequest.tla`
2,211,874 (`HttpRequestOpenEnv.cfg` 2,508,970; the
probes are in their own configuration because a probe found at depth 2
would stop the run before the rules are checked), `Negotiation.tla` 262,144, `SseResponse.tla` 550 (as-is 508),
`RequestTimeout.tla` 3,633, `ResponseBuf.tla` 89 (`MaxCalls = 2`; 133 at `MaxCalls = 3`),
`WsFrameBuf.tla` 411 (`MaxFrames = 2`; 863 at `MaxFrames = 3`; as-is 236),
`ExtractorResponse.tla` 13,448,
`WsConnection.tla` 4,693, `WsDriver.tla` 150,236 (as-is
223,194; a few seconds each, with 4 client messages and 3 keep-alive
ticks), `ShutdownWait.tla` 116, `WsOpTable.tla` 174,118,858 with
`WsOpTable.cfg` (about 15 minutes and a few GB of heap, hence
`NODE_OPTIONS`), 262,481 with `WsOpTableLiveness.cfg` (20 s, temporal
properties included) and 55,161 with `WsOpTableSharedWaker.cfg`; the
as-is config stops at its 7-step trace, and each probe run stops at its
probe. The others take seconds.

## Rerun when

- `HttpRequest.tla`: `transition`, `Reply::status` / `format` / `allow`,
  `Failure`, or `MethodKind` in `src/lifecycle.rs` change; a step is added to
  or moved in `GraphQL::handle` / `respond` or `GraphQLRequest::from_request`
  (they must send exactly the events the table expects; a pair outside it
  panics); a new rejection, method or media type is supported (e.g. the
  incremental-delivery transports); or `params::has_query_key`,
  `decode_get`, `check_content_type`, `read_body` change what they accept;
  or, for persisted operations, `Event::of_response`, `Reply::cache_control`,
  `params::selects_mutation_for`, `params::unsupported_persisted`,
  `has_persisted_identifier`, `GraphQLRequest::execute`, or how
  `artemis-core`'s `PersistedOperations` (`peek_operation`,
  `decide_parts`) or `Server::handles_persisted_requests` resolve a
  request; and once `artemis-server` has an execution-time guard for
  O-1 / O-2 (then `OpenEnv` should pass).
- `Negotiation.tla`: `scan_accept`, `decide_format`, `decide`, `MediaRange`
  or `parse_q` change, or a media type is added.
- `SseResponse.tla`: `sse::transition` or `EventStreamBody::poll_frame`
  change (including the order in which it checks shutdown, the response
  stream and the keep-alive).
- `MultipartBody.tla`: `multipart::transition` or `MultipartBody::poll_frame`
  change (including the order in which it checks shutdown and the response
  stream), feature gates on `Shutdown` / `GraphQL::shutdown` / `MultipartBody`,
  or the part framing changes.
- `ExtractorResponse.tla`: `ExtractStage`, `GraphQLRequest::from_request` /
  `request_mut` / `into_parts` / `execute`, `mutation_over_get_response`, or
  `GraphQLResponse`'s fields / `reply` / `IntoResponse` / `apply_response_headers`
  change.
- `RequestTimeout.tla`: `TimeoutPolicy`, `clamp_request_budget`,
  `prepare_request`, `read_body_with_timeout_boxed`,
  `apply_context_start`, `apply_request_budget`, `finish_context`,
  `timeout_context_hook_boxed`, `execute_sse_boxed`, `execute_multipart_boxed`,
  `finish_executed`, or `Event::ContextTimedOut` / `Reply::ContextTimeout` change.
- `ResponseBuf.tla`: `encode_response_bytes`, `SlabGuard`, `RESPONSE_BUF`, or
  `RESPONSE_SLAB_*` retention/overflow thresholds change.
- `WsFrameBuf.tla`: `frame_buf::{Stage, Event, Action, transition, FrameBuf,
  FrameWriteGuard, FRAME_SLAB_MAX_RETAIN}`, WS `OperationFrames::{next_into,
  complete_into}` / `Connection::{poll_write, teardown_state}`, or SSE /
  Multipart framing panic handling (`EventStreamBody::encode_next`,
  `MultipartBody::encode_part`) change.
- `WsConnection.tla`: `ws::lifecycle` tables, the order of work in
  `connection.rs`'s poll loop, or when operations are polled (only once
  the socket is ready) change.
- `WsOpTable.tla`: `OpTable`, `MultiOps` (`insert`, `remove_slot`,
  `remove_by_id`, `collapse_if_small`, `take_sole`, the index and its
  threshold), `OpWaker`, `ConnWake` (`push_ready`, `drain_ready`,
  `clear_ready`, the `readable` gate), `poll_next_op`, the read loop of
  `poll_conn`, or `impl Drop for OpSlot` change; also for a socket type
  whose read and write wake-ups differ from tokio-tungstenite's.
- `ShutdownWait.tla`: `Shutdown::trigger` or `ShutdownWait::poll` change,
  or tokio's `Notify` changes how `notify_waiters` treats a `Notified`
  created before it (the counter snapshot).
- `WsDriver.tla` / `WsDriverPoll.tla`: anything in `connection.rs`'s
  `ConnState`, `CloseFrameState`, `poll_conn`, `poll_signals`, `poll_write`,
  `should_self_wake` or `on_message` that changes when it reads (the control
  limit), what it queues (`control`, keep-alive), how it closes, flushes or
  answers a close frame, how `BUDGET` yields/parks, or which timers/hooks run
  in which phase; a new socket type whose close handshake differs from axum's.

## Decisions recorded here

- **Status codes the draft says SHOULD and this crate does not use.**
  §5.4 recommends `422` for a request that is not well-formed, fails
  validation, has no determinable operation or fails variable coercion, and
  `294` for a result with both `data` and `errors`. The crate sends `400`
  and `200`. `400` is "an appropriate 4xx" and `200` a 2xx, so both satisfy
  the MUSTs. `422` for executor errors needs the executor to report which
  phase failed (`artemis-core`'s `ExecutionResponse` does not), and using
  it for transport errors only would split one class of error across two
  codes; `294` is not registered with IANA, and §6.1 itself only recommends
  it alongside `application/graphql-response+json`. Both are one-line
  changes in `Failure::status` / `Reply::status` if wanted.
- **Ties and duplicates in `Accept`.** RFC 9110 leaves equal qualities to
  the server: two exact matches prefer `application/graphql-response+json`,
  two wildcard matches `application/json`, and the page wins a tie with the
  GraphQL types. Two equally specific ranges for the same type keep the
  first one's quality.
- **`Accept` present but unparseable** (not visible ASCII) is ignored, as if
  absent.
- **HEAD executes the query** (it is GET's response without content); a
  mutation is refused as over GET.
- **A subscription over POST or GET** is not a new state (modelled as the
  executed operation's type in `HttpRequest.tla`, rerun for PR #32's
  subscriptions): the server's
  `execute` answers it with a request error (`SUBSCRIPTION_NEEDS_STREAM`)
  before any subscribe resolver runs, so it is `Executed { has_data: false }`
  (`400`, `application/graphql-response+json`) like any other request
  error. It is not refused as a mutation over GET would be (`405`): POST
  does not carry it either, and a stream transport (WebSocket, SSE) will be
  a separate service with its own machine. (Event streams came later as
  an opt-in reply on the same service: see below.) Pinned by
  `tests/spec.rs` (`subscription_over_post_is_a_request_error`,
  `subscription_over_get_is_a_request_error`).
- **The context hook's own response** is sent as is (status and media type
  are the application's).
- **SSE on by default.** It only changes what a request whose `Accept`
  lists `text/event-stream` exactly gets; before, such a request was `406`
  unless it also accepted JSON. `GraphQL::sse(false)` restores that.
- **Only distinct connections mode** of graphql-sse; single connection
  mode (reservations, `PUT`, `X-GraphQL-Event-Stream-Token`) is not
  implemented.
- **WebSocket subprotocol.** Only `graphql-transport-ws` is spoken. An
  upgrade that does not offer it is accepted without a subprotocol and
  closed with `4406` (graphql-ws's `CloseCode.SubprotocolNotAcceptable`,
  defined in its `common.ts`, not in PROTOCOL.md); a client offering only
  the legacy `graphql-ws` (subscriptions-transport-ws) gets the same, and
  most clients fail such a handshake themselves.
- **Binary frames** are read as UTF-8 text messages; invalid UTF-8 is
  `4400`.
- **Operation limit.** A subscribe over `max_operations` gets an `error`
  for that id; the connection stays open (the protocol has no close code
  for it).
- **The init timeout ends at `connection_init`**, not at the ack: it does
  not bound the async init hook. This is graphql-ws's PROTOCOL.md
  ("ConnectionInit": the timeout is for the message) and its reference
  server (`src/server.ts`: the timer checks `ctx.connectionInitReceived`).
  `WsDriver.tla` therefore lets a hook stay pending forever (no fairness on
  `HookDone`): a connection whose hook never answers stays in
  `initialising`, answering pings, until the client leaves. Accepted (the
  hook is the application's code); `on_connection_init` documents
  bounding it with `tokio::time::timeout`. The timer is now dropped when
  `connection_init` arrives rather than kept unpolled.
- **The server's own close frame is flushed, not acknowledged**: the
  socket is released once our close frame is flushed (or after 5 s),
  without waiting for the client's reply (RFC 6455 §7.1.1 has the server
  close TCP first; a client that answers later gets a closed socket, which
  clients treat as the end of the handshake).
- **Shutdown has no drain to await.** `Shutdown::trigger` starts closing
  every connection (bounded by the 5 s close timeout each) and ending
  every event stream, but nothing waits for the upgraded WebSocket tasks
  (axum does not track them): a process that exits as soon as
  `axum::serve` returns can lose close frames not yet written. Over
  loopback the `1001` reached the client in each of 3 runs of that exit
  sequence; not changed.
- **Disconnected SSE clients** are noticed by hyper's read side of the
  HTTP/1 connection while it writes the response (closed or half-closed
  connection: the body is dropped at once, `tests/sse.rs`
  `loopback::a_disconnect_is_noticed_without_a_write`), not only at the
  next write. A peer that vanishes without a FIN or RST is noticed when a
  write fails: within a keep-alive interval plus the kernel's
  retransmission timeout.
- **A panic in a source's `Drop`** (P-1, fixed): every path that drops an
  operation (client `complete`, its last frame, after a panic in `poll`,
  closing, the connection future dropped) goes through `impl Drop for
  OpSlot`, which contains it (`drop_isolated`), as tokio's task
  cancellation did when each operation had a task. A source that panics in
  `poll_next` *and* in `Drop` still aborts the process: `artemis-core`'s
  `SourceEventMapper` drops the source during the first unwind, and a
  panic while unwinding cannot unwind. Not changed (core's contract).
- **Sockets for `GraphQLWs::serve`** must keep the read waker apart from
  the write waker (see `WsOpTableSharedWaker.cfg`); axum's WebSocket does.
  Documented on `serve`.
- **Panics.** A panic in an operation's source or mid-serialization
  (`write_json_bytes`) becomes an `error` ("Internal server error") for that
  operation, a panic in the init hook closes with `4500`, a panic in an SSE
  stream or its serialization ends it with a `next` carrying the error, then
  `complete`, and a panic in a `multipart/mixed` stream or its serialization
  ends it with an error part, then the close delimiter. `FrameBuf`'s RAII
  `FrameWriteGuard` clears partial bytes on unwind so no dirty prefix leaks
  into a subsequent frame.

## What they do not cover

- The SSE request side is `HttpRequest.tla`'s; the body's write order
  within one poll and hyper's framing are not modelled (the bytes are
  tested).
- `WsConnection.tla` abstracts message contents (parsing is unit-tested),
  timers to "may fire", and the socket to "takes a frame or not"; the
  slow-consumer and size limits are tested in `tests/ws.rs`.
  `WsDriver.tla` covers the socket level, with one operation id and the
  refusal past `max_operations` left out (a refusal is one more control
  reply, read-gated like a `pong`); its bounds (4 client messages, 3
  ticks, a control limit of 2) say nothing certain about longer runs,
  though every rule it checks is about one queue's length or one
  handshake.
- `WsOpTable.tla` leaves the control queue, the close handshake and the
  timers to `WsDriver.tla`, message contents to the unit tests, and
  models one registration per stream (a stream registered in several
  sources is the stale-waker case). Its bounds: rules on three ids, four
  operations, three at once, five client messages one at a time in the
  socket, no client stall (`WsOpTable.cfg`; ids are symmetric); the
  temporal properties on two ids, two operations, three client messages
  that may all wait in the socket, one stall (`WsOpTableLiveness.cfg`);
  `ID_INDEX_THRESHOLD` is 2 instead of 8. The unit walk covers the real
  threshold. The per-connection framing slab buffer (and its SSE / multipart
  twins) is modelled separately in `WsFrameBuf.tla` (after
  `asis/WsFrameBufAsIs.tla` uncovered cross-operation frame corruption on
  caught mid-serialization panics inside `write_json_bytes`, previously
  assumed impossible here).
- One request at a time: the service holds no mutable state shared between
  requests (`poll_ready` is always ready; `call` clones an `Arc`'d
  configuration), so there is no cross-request machine to model.
- The JSON decoder (`artemis_core::json`) has no implicit state machine to
  make explicit. Its state is the program counter plus `pos` and
  `depth_left`, and it stops at the first error, so the "poisoned" scan state
  that `artemis-parser`'s `StringScan.tla` made explicit (a lexer that keeps
  scanning after an error) cannot arise. `depth_left` is decremented in one
  place (`enter`) and restored on both success exits of `array` / `object`,
  like the parser's nesting guard (`artemis-parser/spec/Nesting.tla`, which
  had no as-is finding either); error paths abandon the parse.
  Its tests cover escapes, surrogate pairs, numbers, depth (including
  siblings at the limit) and trailing data.
- The body-limit path is abstracted to declared length (none, within, over)
  × actual size (within, over); `Limited` enforces the limit mid-stream.
- The example subgraph's startup (bind, build, `axum::serve` with graceful
  shutdown on Ctrl-C) is a straight line with no state of its own.
