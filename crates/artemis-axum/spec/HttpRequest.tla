----------------------------- MODULE HttpRequest -----------------------------
\* Model of one request through the explicit lifecycle in src/lifecycle.rs,
\* driven by `GraphQL::handle` (src/service.rs) and, without the page and the
\* hook, by `GraphQLRequest::from_request` (src/extract.rs). The as-is model
\* that found the bugs is asis/HttpRequestAsIs.tla; the properties are the
\* same.
\*
\* The request is one `Stage` value, moved only by `transition(stage, event)`;
\* `f` is the Delivery: one response in a GraphQL JSON type, an event
\* stream (GraphQL over SSE), or a multipart/mixed response (incremental
\* delivery over HTTP):
\*   Received(method) --Negotiated(page | 406 | format | event stream)-->
\*     Done(Page) | Done(Rejected(NotAcceptable)) |
\*     DecodingQuery(f) (GET, HEAD) | CheckingContentType(f) (POST) |
\*     Done(Rejected(MethodNotAllowed)) (other methods)
\*   DecodingQuery(f) --QueryDecoded(query | mutation | failed)-->
\*     Decoded(f) | Done(Rejected(MutationOverGet)) | Done(Rejected(failure))
\*     (the extractor sends it for a persisted GET only in
\*     GraphQLRequest::execute, once it has the server: ResolveAtExecute)
\*   CheckingContentType(f) --ContentType(ok)--> ReadingBody(f) |
\*     Done(Rejected(UnsupportedMediaType))
\*   ReadingBody(f) --BodyDecoded(ok | failure)--> Decoded(f) | Done(Rejected(failure))
\*     (including Failure::RequestTimeout -> 408)
\*   Decoded(f) --Context(ok)--> Executing(f) | Done(Hook)
\*   Decoded(f) --ContextTimedOut--> Done(ContextTimeout)   (504)
\*   Executing(Single(f)) --Executed(outcome)--> Done(Executed(f, outcome))
\*   Executing(EventStream) --Streamed--> Done(EventStream)
\*   Executing(Multipart) --Streamed--> Done(Multipart)
\*   Executing(Multipart) --Executed(outcome /= data)--> Done(Executed(gql, outcome))
\*   Executing(f) --Refused--> Done(Rejected(MutationOverGet))   (any f)
\* and what is sent is decided by one table on the final `Reply`
\* (`Reply::status`, `Reply::format`, `Reply::allow`, `Reply::cache_control`;
\* Respond below).
\* Pinned by lifecycle::tests::transition_agrees_with_the_model_on_every_pair
\* (all 41 x 31 (Stage, Event) pairs) and
\* lifecycle::tests::reply_table_agrees_with_the_model (every Reply). The
\* `Accept` decision is abstracted to qualities here; its full table (ranges,
\* wildcards, specificity, ties) is Negotiation.tla.
\*
\* One request is modelled: the service holds no mutable state shared
\* between requests (`poll_ready` is always ready, `call` clones Arc'd
\* configuration), so requests do not interact. The server does: since
\* PR #53 a request may name its document by a persisted identifier
\* (`documentId`, or `extensions.persistedQuery` with no `query`) that the
\* server resolves from its store (APQ cache, trusted manifest, a custom
\* store or a custom REQUEST-phase instrumentation) when it executes. The
\* store is the environment: what a GET's check peeks when the request is
\* decoded (`seen.peeked`) and what execution resolves (`seen.operation`)
\* are chosen separately; they agree unless `OpenEnv` lets the store change
\* in between (an APQ registration by a concurrent request) or lets a
\* custom resolver the transport cannot peek resolve to a mutation.
\*
\* The execution outcome is one of five (`Outcome` in lifecycle.rs, one
\* classification of the response's errors in lifecycle.rs): `data`; a
\* request error; an APQ retry signal (PERSISTED_QUERY_NOT_FOUND /
\* PERSISTED_QUERY_NOT_SUPPORTED: 200 and `Cache-Control: private,
\* no-cache, must-revalidate`, as Apollo Server and Router send them); a
\* trusted-store miss (PERSISTED_QUERY_NOT_IN_LIST: 400, the same
\* `Cache-Control`); or an execution timeout (REQUEST_TIMEOUT: 504).
\*
\* `Fixed = FALSE` (asis/HttpRequestPersistedAsIs.cfg) is the code as PRs
\* #52, #53 and #57 left it: an empty `query` counted as a persisted
\* request (P-1), and the `GraphQLRequest` extractor, which has no server
\* when it decodes, never checked a persisted operation's type (P-2).
\* `OpenEnv = TRUE` (HttpRequestOpenEnv.cfg) lets the store change between
\* the check and execution, or a custom resolver the transport cannot peek
\* resolve a GET to a mutation: findings O-1 and O-2 (spec/README.md).
\* `Guard = TRUE` is the fix: the transport restricts a GET's (and HEAD's)
\* request to queries and subscriptions (`Request::allowed_operations`), and
\* the server refuses a mutation it selects for it before running anything
\* (`OPERATION_NOT_ALLOWED`), whatever resolved the document; the transport
\* answers that refusal (`Refused`) as its own decode-time check answers a
\* mutation it can see. `Guard = FALSE` is the code before it
\* (asis/HttpRequestOpenEnvAsIs.cfg, asis/HttpRequestPersistedAsIs.cfg).
EXTENDS Naturals

CONSTANTS Fixed, OpenEnv, Guard

Q == 0..2
Methods == {"GET", "HEAD", "POST", "PUT"}
Formats == {"gql", "json", "sse", "multipart"}
Unset == "?"

\* The request line and headers are fixed in Init. What the later stages
\* read (the query string, the body, the hook's verdict, the result) is
\* chosen by the stage that reads it and recorded in `seen`, so a request
\* rejected early does not multiply the state space by inputs never read.
Heads == [
    method     : Methods,
    acceptSent : BOOLEAN,         \* an Accept header with at least one range
    qGql       : Q,               \* application/graphql-response+json
    qJson      : Q,               \* application/json
    qHtml      : Q,               \* text/html, listed explicitly
    qSse       : Q,               \* text/event-stream, listed explicitly
    qMixed     : Q,               \* multipart/mixed, listed explicitly
    graphiql   : BOOLEAN,         \* feature on and GraphQL::graphiql(true)
    sseOn      : BOOLEAN,         \* feature on and GraphQL::sse(true)
    mixedOn    : BOOLEAN,         \* GraphQL::multipart(true)
    queryKey   : {"none", "plain", "encoded"}, \* GET: no key, `query`, `%71uery`
                                  \* (or `documentId`, `extensions`: has_query_key)
    entry      : {"service", "extractor"},     \* GraphQL::handle or GraphQLRequest
    persisted  : {"off", "builtin", "custom"}  \* the server's handles_persisted_requests():
                                  \* neither, PersistedOperations, a custom REQUEST hook
]
Seen == [
    paramsOk    : {Unset, "yes", "no"},   \* GET: the query string decodes
    selects     : {Unset, "query", "mutation", "subscription"},  \* GET: the check's verdict
    carries     : {Unset, "text", "empty", "id"},  \* `query` text, `query: ""` and no
                                  \* identifier, or only an identifier
    peeked      : {Unset, "miss", "query", "mutation", "subscription"},  \* GET: the
                                  \* stored operation as the check saw it (Unset: not peeked)
    operation   : {Unset, "none", "query", "mutation", "subscription", "refused"},
                                  \* what was executed ("none": no operation resolved;
                                  \* "refused": a mutation the server selected and refused)
    contentType : {Unset, "json", "other"},
    declared    : {Unset, "none", "small", "large"},  \* Content-Length vs limit
    actual      : {Unset, "small", "large", "timeout"}, \* bytes the body yields (or 408 timeout)
    bodyOk      : {Unset, "yes", "no"},   \* JSON parses into well-formed params
    hook        : {Unset, "none", "accept", "reject", "timeout"},
    outcome     : {Unset, "data", "requestError", "apqRetry", "notInList", "timeout", "refused"}
]
NothingSeen == [paramsOk |-> Unset, selects |-> Unset, contentType |-> Unset,
                declared |-> Unset, actual |-> Unset, bodyOk |-> Unset,
                hook |-> Unset, outcome |-> Unset, operation |-> Unset,
                carries |-> Unset, peeked |-> Unset]

VARIABLES
    in,       \* request line and headers (fixed)
    seen,     \* what later stages read
    stage,    \* the Stage's name
    fmt,      \* the Stage's negotiated format, "none" before negotiation
    reply,    \* the final Reply, "none" until Done
    status,   \* HTTP status sent (0 before done)        } Respond(reply),
    ctype,    \* Content-Type sent                       } set once, when
    allow,    \* Allow header                            } stage is Done
    cache,    \* Cache-Control set by the reply          }
    executed  \* whether the server (or the unsupported-persisted answer) ran

vars == <<in, seen, stage, fmt, reply, status, ctype, allow, cache, executed>>

Stages == {"received", "decodingQuery", "checkingContentType", "readingBody",
           "decoded", "executing", "done"}
Replies == {"page", "hook", "contextTimeout", "notAcceptable", "methodNotAllowed",
            "mutationOverGet", "unsupportedMediaType", "payloadTooLarge",
            "requestTimeout", "badRequest", "data", "noData", "apqRetry",
            "notInList", "timeout", "eventStream", "multipart"}

TypeOK ==
    /\ in \in Heads
    /\ seen \in Seen
    /\ stage \in Stages
    /\ fmt \in Formats \cup {"none"}
    /\ reply \in Replies \cup {"none"}
    /\ status \in {0, 200, 400, 401, 405, 406, 408, 413, 415, 504}
    /\ ctype \in {"gql", "json", "html", "sse", "multipart", "custom", "none"}
    /\ allow \in {"none", "POST", "GET, HEAD, POST"}
    /\ cache \in {"none", "noCache"}
    /\ executed \in BOOLEAN

Init ==
    /\ in \in Heads
    /\ in.acceptSent = FALSE =>
         (in.qGql = 0 /\ in.qJson = 0 /\ in.qHtml = 0 /\ in.qSse = 0 /\ in.qMixed = 0)
    /\ in.method \notin {"GET", "HEAD"} => in.queryKey = "none"
    \* The extractor negotiates without the page, streams or multipart, and
    \* has no context hook.
    /\ in.entry = "extractor" => (~in.graphiql /\ ~in.sseOn /\ ~in.mixedOn)
    /\ seen = NothingSeen
    /\ stage = "received" /\ fmt = "none" /\ reply = "none"
    /\ status = 0 /\ ctype = "none" /\ allow = "none" /\ cache = "none"
    /\ executed = FALSE

\* Reply::status / Reply::format / Reply::allow / Reply::cache_control
\* (lifecycle.rs). "hook" is the hook's own response (401 stands for it). A
\* 2xx GraphQL body is in the negotiated type; every other GraphQL body in
\* graphql-response+json (§5.1), except 406. "apqRetry" and "notInList" are
\* Reply::Executed with Outcome::PersistedRetry / PersistedNotInList.
CacheOf(r) == IF r \in {"apqRetry", "notInList"} THEN "noCache" ELSE "none"
Respond(r, f) ==
    CASE r = "page"                 -> <<200, "html", "none">>
      [] r = "hook"                 -> <<401, "custom", "none">>
      [] r = "contextTimeout"       -> <<504, "gql", "none">>
      [] r = "notAcceptable"        -> <<406, "json", "none">>
      [] r = "methodNotAllowed"     -> <<405, "gql", "GET, HEAD, POST">>
      [] r = "mutationOverGet"      -> <<405, "gql", "POST">>
      [] r = "unsupportedMediaType" -> <<415, "gql", "none">>
      [] r = "payloadTooLarge"      -> <<413, "gql", "none">>
      [] r = "requestTimeout"       -> <<408, "gql", "none">>
      [] r = "badRequest"           -> <<400, "gql", "none">>
      [] r = "data"                 -> <<200, f, "none">>
      [] r = "noData"               -> <<400, "gql", "none">>
      [] r = "apqRetry"             -> <<200, f, "none">>
      [] r = "notInList"            -> <<400, "gql", "none">>
      [] r = "timeout"              -> <<504, "gql", "none">>
      [] r = "eventStream"          -> <<200, "sse", "none">>
      [] r = "multipart"            -> <<200, "multipart", "none">>

Finish(r) ==
    LET out == Respond(r, fmt) IN
    /\ stage' = "done" /\ reply' = r
    /\ status' = out[1] /\ ctype' = out[2] /\ allow' = out[3]
    /\ cache' = CacheOf(r)
Goto(st) == stage' = st /\ UNCHANGED <<reply, status, ctype, allow, cache>>

Safe == in.method \in {"GET", "HEAD"}

\* lifecycle.rs decide_format, at the level of qualities.
NegotiateFormat ==
    IF ~in.acceptSent THEN "json"
    ELSE IF in.qGql = 0 /\ in.qJson = 0 THEN "none"
    ELSE IF in.qJson > in.qGql THEN "json" ELSE "gql"
\* service.rs page_candidate: the page is on, GET or HEAD, and no `query`
\* key once keys are decoded (params::has_query_key).
PageCandidate == in.graphiql /\ Safe /\ in.queryKey = "none"
\* The stream's quality: an explicit text/event-stream, streams on.
SseQ == IF in.sseOn THEN in.qSse ELSE 0
\* The multipart response's quality: an explicit multipart/mixed, on.
MixedQ == IF in.mixedOn THEN in.qMixed ELSE 0
\* lifecycle.rs decide
Negotiated ==
    IF PageCandidate /\ in.qHtml > 0 /\ in.qHtml >= in.qGql /\ in.qHtml >= in.qJson
       /\ in.qHtml >= SseQ /\ in.qHtml >= MixedQ
    THEN "page"
    ELSE IF SseQ > 0 /\ SseQ >= in.qGql /\ SseQ >= in.qJson /\ SseQ >= MixedQ THEN "sse"
    ELSE IF MixedQ > 0 /\ MixedQ >= in.qGql /\ MixedQ >= in.qJson THEN "multipart"
    ELSE NegotiateFormat

\* (Received(m), Negotiated(n))
Receive ==
    /\ stage = "received"
    /\ LET n == Negotiated IN
       IF n = "page" THEN Finish("page") /\ UNCHANGED fmt
       ELSE IF n = "none" THEN Finish("notAcceptable") /\ UNCHANGED fmt
       ELSE /\ fmt' = n
            /\ CASE Safe -> Goto("decodingQuery")
                 [] in.method = "POST" -> Goto("checkingContentType")
                 [] OTHER -> Finish("methodNotAllowed")
    /\ UNCHANGED <<in, seen, executed>>

\* Whether the check can peek the store when the GET is decoded: the
\* service passes its server to decode_get; the extractor has none
\* (`decode_get(query, None)`), and a custom REQUEST hook has no store
\* to peek (`Server::persisted_operations()` is None).
PeekAtDecode == in.entry = "service" /\ in.persisted = "builtin"
\* What a peek of the store may see: nothing, or the stored operation.
Peeks == {"miss", "query", "mutation", "subscription"}
\* The check's verdict on a peeked operation: `selects_mutation` only tells
\* a mutation from the rest.
Verdict(p) == IF p = "mutation" THEN "mutation" ELSE "query"

\* (DecodingQuery(f), QueryDecoded(sel)): extract.rs decode_get + query_event.
\* `query` text is checked as written (a subscription is decoded like a
\* query); `query: ""` defines nothing; an identifier is peeked when there
\* is a store to peek (params::selects_mutation_for_params). Fixed: when
\* there is none yet (the extractor), the GET stays in DecodingQuery and
\* the check runs when GraphQLRequest::execute is given the server
\* (ResolveAtExecute).
DecodeQuery ==
    /\ stage = "decodingQuery"
    /\ seen.paramsOk = Unset
    /\ \E ok \in {"yes", "no"}, c \in {"text", "empty", "id"},
         sel \in {"query", "mutation", "subscription"}, p \in Peeks :
         /\ c /= "text" => sel = "query"
         /\ (c /= "id" \/ ~PeekAtDecode) => p = "miss"
         /\ LET peeked == IF c = "id" /\ PeekAtDecode THEN p ELSE Unset
                 verdict == IF c = "id" /\ PeekAtDecode THEN Verdict(p) ELSE sel
                 deferred == Fixed /\ c = "id" /\ in.entry = "extractor"
                             /\ in.persisted = "builtin"
             IN
             /\ seen' = [seen EXCEPT !.paramsOk = ok, !.selects = IF deferred THEN Unset ELSE verdict,
                                     !.carries = c, !.peeked = peeked]
             /\ IF in.queryKey = "none" \/ ok = "no" THEN Finish("badRequest")
                ELSE IF deferred THEN Goto("decodingQuery")
                ELSE IF verdict = "mutation" THEN Finish("mutationOverGet")
                ELSE Goto("decoded")
    /\ UNCHANGED <<in, fmt, executed>>

\* Fixed only: GraphQLRequest::execute finishes the extractor's GET check
\* with the server (QueryDecoded from DecodingQuery, the same pair as the
\* service's), then executes.
ResolveAtExecute ==
    /\ stage = "decodingQuery"
    /\ seen.paramsOk = "yes"
    /\ \E p \in Peeks :
         /\ seen' = [seen EXCEPT !.selects = Verdict(p), !.peeked = p]
         /\ IF Verdict(p) = "mutation" THEN Finish("mutationOverGet") ELSE Goto("decoded")
    /\ UNCHANGED <<in, fmt, executed>>

\* (CheckingContentType(f), ContentType(ok)): params::check_content_type.
CheckContentType ==
    /\ stage = "checkingContentType"
    /\ \E ct \in {"json", "other"} :
         /\ seen' = [seen EXCEPT !.contentType = ct]
         /\ IF ct /= "json" THEN Finish("unsupportedMediaType") ELSE Goto("readingBody")
    /\ UNCHANGED <<in, fmt, executed>>

\* (ReadingBody(f), BodyDecoded(r)): service.rs read_body (declared length,
\* then Limited / optional request timeout) and params::from_json_body; body_event.
ReadBody ==
    /\ stage = "readingBody"
    /\ \E d \in {"none", "small", "large"}, a \in {"small", "large", "timeout"},
          ok \in {"yes", "no"}, c \in {"text", "empty", "id"} :
         /\ (a = "timeout" => (in.entry = "service" /\ d /= "large" /\ ok = "no" /\ c = "text"))
         /\ seen' = [seen EXCEPT !.declared = d, !.actual = a, !.bodyOk = ok, !.carries = c]
         /\ IF d = "large" \/ a = "large" THEN Finish("payloadTooLarge")
            ELSE IF a = "timeout" THEN Finish("requestTimeout")
            ELSE IF ok = "no" THEN Finish("badRequest")
            ELSE Goto("decoded")
    /\ UNCHANGED <<in, fmt, executed>>

\* (Decoded(f), Context(ok) | ContextTimedOut)
Context ==
    /\ stage = "decoded"
    /\ \E h \in (IF in.entry = "extractor" THEN {"none"} ELSE {"none", "accept", "reject", "timeout"}) :
         /\ seen' = [seen EXCEPT !.hook = h]
         /\ IF h = "reject" THEN Finish("hook")
            ELSE IF h = "timeout" THEN Finish("contextTimeout")
            ELSE Goto("executing")
    /\ UNCHANGED <<in, fmt, executed>>

\* What the request executes, and with what outcome. The transport answers
\* PERSISTED_QUERY_NOT_SUPPORTED itself (an APQ retry signal) when the
\* server handles no persisted requests and the request is a persisted
\* one (service.rs execute_stage, GraphQLRequest::execute, params.rs
\* unsupported_persisted); as-is (P-1) an empty `query` counted as one.
\* Otherwise: text is the operation its parameters select (any for a
\* POST); an empty query is a syntax error; an identifier resolves to the
\* stored operation, or to none (a miss: an APQ retry, not in the list, or
\* another request error). A store peeked when the GET was decoded holds
\* the same operation now, or (OpenEnv) any. A custom resolver is opaque:
\* it may resolve a GET to a mutation only under OpenEnv.
Unsupported ==
    /\ in.persisted = "off"
    /\ IF Fixed THEN seen.carries = "id" ELSE seen.carries \in {"empty", "id"}
AnyOp == {"none", "query", "mutation", "subscription"}
Resolves ==
    IF Unsupported THEN {"none"}
    ELSE IF seen.carries = "text"
         THEN (IF Safe THEN {seen.selects} ELSE {"query", "mutation", "subscription"})
    ELSE IF seen.carries = "empty" THEN {"none"}
    ELSE IF seen.peeked \in {"query", "mutation", "subscription"}
         THEN (IF OpenEnv THEN AnyOp ELSE {seen.peeked})
    ELSE IF seen.peeked = "miss" /\ in.persisted = "builtin"
         THEN (IF OpenEnv THEN AnyOp ELSE {"none"})
    ELSE IF Safe /\ in.persisted = "custom" /\ ~OpenEnv
         THEN {"none", "query", "subscription"}
    ELSE AnyOp
Outcomes(op) ==
    IF Unsupported THEN {"apqRetry"}
    ELSE CASE op = "none"         -> (IF seen.carries = "id"
                                      THEN {"apqRetry", "notInList", "requestError"}
                                      ELSE {"requestError"})
           [] op = "subscription" -> {"requestError"}
           [] OTHER               -> {"data", "requestError", "timeout"}
ReplyOf(o) == CASE o = "data" -> "data" [] o = "requestError" -> "noData"
                [] o = "apqRetry" -> "apqRetry" [] o = "notInList" -> "notInList"
                [] o = "timeout" -> "timeout"

\* The server's operation guard: a GET's (or HEAD's) request may not run a
\* mutation, so one the server selects is refused before anything runs, on
\* every entry point (`execute`, `subscribe`, `execute_incremental`).
Refuses(op) == Guard /\ Safe /\ op = "mutation"
\* (Executing(f), Refused): answered as the decode-time check (any f).
Refuse ==
    /\ seen' = [seen EXCEPT !.outcome = "refused", !.operation = "refused"]
    /\ Finish("mutationOverGet")

\* (Executing(Single(f)), Executed(outcome)). `Server::execute` answers a
\* subscription operation with a request error before any subscribe
\* resolver runs (SUBSCRIPTION_NEEDS_STREAM, no `data`).
Execute ==
    /\ stage = "executing"
    /\ fmt \notin {"sse", "multipart"}
    /\ \E op \in Resolves :
         IF Refuses(op) THEN Refuse
         ELSE \E o \in Outcomes(op) :
         /\ seen' = [seen EXCEPT !.outcome = o, !.operation = op]
         /\ Finish(ReplyOf(o))
    /\ executed' = TRUE
    /\ UNCHANGED <<in, fmt>>

\* (Executing(EventStream), Streamed): `Server::subscribe` runs any
\* operation; a request error (an APQ signal too) is the stream's one
\* `next` event (GraphQL over SSE: validation errors "MUST be reported
\* through an accepted SSE connection"), so every outcome is a 200 event
\* stream.
Stream ==
    /\ stage = "executing"
    /\ fmt = "sse"
    /\ \E op \in Resolves :
         IF Refuses(op) THEN Refuse
         ELSE \E o \in (Outcomes(op) \cup (IF op = "subscription" THEN {"data", "timeout"} ELSE {})) :
         /\ seen' = [seen EXCEPT !.outcome = o, !.operation = op]
         /\ Finish("eventStream")
    /\ executed' = TRUE
    /\ UNCHANGED <<in, fmt>>

\* (Executing(Multipart), Streamed | Executed(outcome)):
\* `Server::execute_incremental` runs a query or mutation as its payloads, a
\* 200 multipart response; anything else (a request error, a subscription,
\* an APQ signal) has no payloads and is one GraphQL response labelled
\* graphql-response+json.
Multipart ==
    /\ stage = "executing"
    /\ fmt = "multipart"
    /\ \E op \in Resolves :
         IF Refuses(op) THEN Refuse
         ELSE \E o \in Outcomes(op) :
         /\ seen' = [seen EXCEPT !.outcome = o, !.operation = op]
         /\ IF o = "data" THEN Finish("multipart")
            ELSE LET out == Respond(ReplyOf(o), "gql") IN
                 /\ stage' = "done" /\ reply' = ReplyOf(o)
                 /\ status' = out[1] /\ ctype' = out[2] /\ allow' = out[3]
                 /\ cache' = CacheOf(ReplyOf(o))
    /\ executed' = TRUE
    /\ UNCHANGED <<in, fmt>>

Steps == Receive \/ DecodeQuery \/ ResolveAtExecute \/ CheckContentType \/ ReadBody
         \/ Context \/ Execute \/ Stream \/ Multipart
Terminated == stage = "done" /\ UNCHANGED vars

Next == Steps \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(Steps)

-----------------------------------------------------------------------------
\* Properties (the same as asis/HttpRequestAsIs.tla). "§" is the
\* GraphQL-over-HTTP draft (http-spec.graphql.org/draft, fetched 2026-12-05).

Done == stage = "done"
GraphQLBody == ctype \in {"gql", "json"}
MaxQ == IF in.qGql > in.qJson THEN in.qGql ELSE in.qJson
QOf(c) == IF c = "gql" THEN in.qGql ELSE in.qJson
WellFormed ==
    /\ (in.method = "POST") =>
         (seen.contentType = "json" /\ seen.declared \in {"none", "small"}
          /\ seen.actual = "small" /\ seen.bodyOk = "yes")
    /\ Safe => (in.queryKey /= "none" /\ seen.paramsOk = "yes")

\* §5.4: "If the GraphQL result does not contain the data entry ... the
\* server MUST reply with an appropriate 4xx or 5xx status code" (for every
\* media type), and a result with non-null data MUST be 2xx. The one
\* exception is the APQ retry signal, which Apollo Server and Router send
\* as 200 (PR #53's sources) so that client and router retry logic sees
\* it: a conflict between the two specifications, recorded in
\* spec/README.md, not resolved here.
ApqRetry == executed /\ seen.outcome = "apqRetry"
RequestErrorIsNot2xx ==
    (Done /\ GraphQLBody /\ ~(executed /\ seen.outcome = "data") /\ ~ApqRetry) => status >= 400
DataIs2xx == (Done /\ executed /\ seen.outcome = "data") => status = 200
\* Apollo's APQ protocol: the retry signal is 200, never cached; a
\* trusted-store miss is 400, never cached; nothing else carries the
\* header.
ApqRetryIs200 == (Done /\ GraphQLBody /\ ApqRetry) => (status = 200 /\ cache = "noCache")
NotInListIs400 ==
    (Done /\ GraphQLBody /\ executed /\ seen.outcome = "notInList")
        => (status = 400 /\ ctype = "gql" /\ cache = "noCache")
NoCacheOnlyForPersistedErrors ==
    (Done /\ cache = "noCache") => (executed /\ seen.outcome \in {"apqRetry", "notInList"})
\* An empty `query` with no identifier is not a persisted request: it is
\* executed and fails to parse (a request error), as before PR #53, never
\* answered with the APQ retry signal (P-1).
EmptyQueryIsRequestError ==
    (Done /\ executed /\ seen.carries = "empty") => seen.outcome = "requestError"
\* The transport answers PERSISTED_QUERY_NOT_SUPPORTED only for a persisted
\* request to a server that handles none.
NotSupportedOnlyForIdentifiers ==
    (executed /\ seen.operation = "none" /\ seen.outcome = "apqRetry") => seen.carries = "id"

\* §5.1: a legacy client (application/json, or no Accept) is served "as if
\* the request had specified Accept: application/graphql-response+json,
\* except any response that produces a 2xx status code should replace the
\* Content-Type header with Content-Type: application/json".
Non2xxIsGraphQLResponseJson ==
    (Done /\ GraphQLBody /\ status >= 400 /\ status /= 406) => ctype = "gql"
\* The exception: an APQ retry signal to a request that negotiated
\* multipart/mixed is labelled graphql-response+json, which the client may
\* not have listed (M-1 in spec/README.md: "200 in the negotiated media
\* type" has no JSON type to use; reported, not changed).
SuccessIsNegotiated ==
    (Done /\ GraphQLBody /\ status < 300) => (ctype = fmt \/ (fmt = "multipart" /\ ApqRetry))

\* §5.1: "the server MUST respect the given Accept header and attempt to
\* encode the response in the highest priority media type listed that is
\* supported". With the page on, text/html is one of those types.
PageRespectsAccept == (Done /\ ctype = "html")
                          => (in.qHtml >= MaxQ /\ in.qHtml >= SseQ /\ in.qHtml >= MixedQ)
NegotiatedIsPreferred ==
    (Done /\ GraphQLBody /\ status < 300 /\ in.acceptSent /\ fmt /= "multipart")
        => QOf(ctype) = MaxQ /\ MaxQ > 0
\* A request that carries a query is a GraphQL request, never the page.
PageOnlyWithoutQuery == (Done /\ ctype = "html") => in.queryKey = "none"
\* §5.1: 406 "and stop processing the request" only when nothing is acceptable.
NotAcceptableIffNothingAcceptable ==
    Done => ((status = 406) <=>
               (in.acceptSent /\ in.qGql = 0 /\ in.qJson = 0 /\ SseQ = 0 /\ MixedQ = 0
                /\ ctype /= "html"))

\* RFC 9110 §9.1 "All general-purpose servers MUST support the methods GET
\* and HEAD", which the draft defers to (§5 Note): HEAD is answered like GET.
HeadIsServed == (Done /\ in.method = "HEAD" /\ status = 405)
                    => (seen.selects = "mutation" \/ seen.outcome = "refused")
\* §4.3: "GET requests MUST NOT be used for executing mutation operations";
\* Appendix A (persisted documents) repeats it for a `documentId` naming a
\* mutation. About the operation executed, not the one the check saw.
NoMutationOverSafeMethod == (executed /\ Safe) => seen.operation /= "mutation"
\* The server's refusal is answered exactly as the decode-time check's
\* (status, Allow, media type; the body is the same rejection), on every
\* delivery, and only a GET or HEAD is refused.
LateRefusalIsTheEarlyOne ==
    (Done /\ seen.outcome = "refused")
        => (reply = "mutationOverGet" /\ <<status, ctype, allow>> = Respond("mutationOverGet", fmt))
RefusedOnlyOverSafeMethod == (seen.outcome = "refused") => Safe
\* §4.3 Note / RFC 9110 §15.5.6: 405 carries Allow.
AllowIff405 == Done => ((status = 405) <=> (allow /= "none"))
\* A subscription over plain HTTP is a request error (400,
\* application/graphql-response+json), never a 405 and never a 2xx.
SubscriptionIsRequestError ==
    (Done /\ seen.operation = "subscription" /\ fmt /= "sse")
        => (status = 400 /\ ctype = "gql" /\ allow = "none")
\* GraphQL over SSE: a request that negotiated the stream and is
\* well-formed is always a 200 text/event-stream (subscriptions, other
\* operations and request errors alike), unless the hook answers itself.
StreamIs200 == (Done /\ executed /\ fmt = "sse" /\ seen.outcome /= "refused")
                  => (status = 200 /\ ctype = "sse")
\* A stream is sent only to a client that listed text/event-stream at least
\* as high as the GraphQL JSON types, with streams on.
StreamRespectsAccept == (Done /\ ctype = "sse") => (SseQ > 0 /\ SseQ >= MaxQ)
\* A multipart response only for a client that listed multipart/mixed at
\* least as high as the GraphQL JSON types (and above the event stream), on.
MultipartRespectsAccept == (Done /\ ctype = "multipart")
                               => (MixedQ > 0 /\ MixedQ >= MaxQ /\ MixedQ > SseQ)
\* A multipart response always carries data: request errors are not parts.
MultipartHasData == (Done /\ ctype = "multipart") => seen.outcome = "data"
\* Request timeouts: 408 for slow POST body read, 504 for async context hook
\* timeout (never streamed), 504 for single/multipart pre-stream execution
\* timeout (SSE execution timeouts stream as 200 text/event-stream).
RequestTimeoutIs408 ==
    (Done /\ reply = "requestTimeout")
        => (status = 408 /\ ctype = "gql" /\ allow = "none" /\ cache = "none" /\ ~executed)
ContextTimeoutIs504 ==
    (Done /\ reply = "contextTimeout")
        => (status = 504 /\ ctype = "gql" /\ allow = "none" /\ cache = "none" /\ ~executed)
ExecutionTimeoutIs504 ==
    (Done /\ GraphQLBody /\ executed /\ seen.outcome = "timeout")
        => (status = 504 /\ ctype = "gql" /\ allow = "none" /\ cache = "none")
\* Malformed requests are rejected before any stream, with their status.
MalformedIsNotStreamed == (Done /\ ~executed) => ctype \notin {"sse", "multipart"}
ExecutesOnlyWellFormed == executed => (WellFormed /\ seen.hook \notin {"reject", "timeout"})
\* The stage is Done exactly when a reply is decided; Done is final.
ReplyIffDone == (stage = "done") <=> (reply /= "none")
DoneIsFinal == [][stage = "done" => UNCHANGED vars]_vars
Finishes == <>Done

\* Probes: each outcome is reachable.
ProbeOkGql == ~(Done /\ status = 200 /\ ctype = "gql")
ProbeOkJson == ~(Done /\ status = 200 /\ ctype = "json")
ProbeRequestError == ~(Done /\ executed /\ status = 400)
ProbeMalformed == ~(Done /\ ~executed /\ status = 400)
ProbeMutationOverGet == ~(Done /\ status = 405 /\ allow = "POST")
ProbeMethod == ~(Done /\ status = 405 /\ allow /= "POST")
ProbeNotAcceptable == ~(Done /\ status = 406)
ProbeTooLarge == ~(Done /\ status = 413)
ProbeUnsupportedType == ~(Done /\ status = 415)
ProbeHookRejects == ~(Done /\ ctype = "custom")
ProbePage == ~(Done /\ ctype = "html")
ProbeSubscriptionOverPost == ~(Done /\ executed /\ in.method = "POST" /\ seen.operation = "subscription" /\ fmt /= "sse")
ProbeSubscriptionStreams == ~(Done /\ ctype = "sse" /\ seen.operation = "subscription")
ProbeStreamedRequestError == ~(Done /\ ctype = "sse" /\ seen.outcome = "requestError")
ProbeStreamRejected == ~(Done /\ fmt = "sse" /\ ~executed /\ status = 400)
ProbeMultipart == ~(Done /\ ctype = "multipart")
ProbeMultipartRequestError == ~(Done /\ fmt = "multipart" /\ executed /\ status = 400)
ProbeSubscriptionOverGet == ~(Done /\ executed /\ Safe /\ seen.operation = "subscription" /\ fmt /= "sse")
\* Persisted operations (PR #53).
ProbeApqRetry == ~(Done /\ ApqRetry /\ status = 200 /\ ctype = "json" /\ cache = "noCache")
ProbeNotInList == ~(Done /\ executed /\ seen.outcome = "notInList")
ProbeUnsupported == ~(Done /\ ApqRetry /\ in.persisted = "off")
ProbePersistedHitOverGet == ~(Done /\ executed /\ Safe /\ seen.carries = "id" /\ seen.outcome = "data")
ProbePersistedMutationRefused == ~(Done /\ status = 405 /\ seen.carries = "id" /\ in.entry = "service")
ProbeExtractorRefuses == ~(Done /\ status = 405 /\ seen.carries = "id" /\ in.entry = "extractor")
ProbeEmptyQuery == ~(Done /\ executed /\ seen.carries = "empty")
ProbePersistedMutationOverPost == ~(Done /\ executed /\ seen.carries = "id" /\ seen.operation = "mutation")
ProbeApqRetryStreams == ~(Done /\ ApqRetry /\ ctype = "sse")
ProbeApqRetryUnderMultipart == ~(Done /\ ApqRetry /\ fmt = "multipart" /\ status = 200)
ProbeCustomResolver == ~(Done /\ executed /\ Safe /\ in.persisted = "custom" /\ seen.carries = "id")
\* The operation guard (OpenEnv only: in the closed environment the
\* decode-time check sees every mutation a GET can select).
ProbeLateRefusal == ~(Done /\ seen.outcome = "refused" /\ in.entry = "service" /\ fmt = "gql")
ProbeLateRefusalExtractor == ~(Done /\ seen.outcome = "refused" /\ in.entry = "extractor")
ProbeLateRefusalHead == ~(Done /\ seen.outcome = "refused" /\ in.method = "HEAD")
ProbeLateRefusalStream == ~(Done /\ seen.outcome = "refused" /\ fmt = "sse")
ProbeLateRefusalMultipart == ~(Done /\ seen.outcome = "refused" /\ fmt = "multipart")
ProbeLateRefusalCustom == ~(Done /\ seen.outcome = "refused" /\ in.persisted = "custom")
ProbeSubscriptionStreamsOverGet ==
    ~(Done /\ Safe /\ ctype = "sse" /\ seen.operation = "subscription" /\ seen.carries = "id")
\* Request, context-hook, and execution timeouts.
ProbeRequestTimeout408 == ~(Done /\ reply = "requestTimeout" /\ status = 408 /\ ~executed)
ProbeContextTimeout504 == ~(Done /\ reply = "contextTimeout" /\ status = 504 /\ fmt \in {"gql", "json"})
ProbeContextTimeoutSse == ~(Done /\ reply = "contextTimeout" /\ status = 504 /\ fmt = "sse" /\ ctype = "gql")
ProbeExecTimeout504 == ~(Done /\ executed /\ seen.outcome = "timeout" /\ status = 504 /\ fmt \in {"gql", "json"})
ProbeMultipartTimeout504 == ~(Done /\ executed /\ fmt = "multipart" /\ seen.outcome = "timeout" /\ status = 504 /\ ctype = "gql")
ProbeSseExecTimeout == ~(Done /\ executed /\ fmt = "sse" /\ seen.outcome = "timeout" /\ status = 200 /\ ctype = "sse")
=============================================================================
