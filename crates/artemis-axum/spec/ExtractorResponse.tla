-------------------------- MODULE ExtractorResponse --------------------------
\* Model of `GraphQLRequest` (src/extract.rs) and `GraphQLResponse`
\* (src/response.rs) across handler mutations (`request_mut`, `into_parts`,
\* mutating `pub GraphQLResponse.response` / `.format`, and re-wrapping via
\* `GraphQLResponse::new`).
\*
\* Complements `HttpRequest.tla` (which models the full HTTP pipeline from
\* `Received` to `Done`) by zooming into the two implicit state machines
\* between extraction and `IntoResponse`:
\*
\* 1. `GraphQLRequest`:
\*    - As-is (`Fixed = FALSE`): stores only `get_check_pending: bool`
\*      (collapsing `Post` and inline-checked `Safe` GET/HEAD into `false`),
\*      discarding `MethodKind::Safe`. A handler calling `request_mut()` to
\*      replace the `Request` (resetting `allowed_operations` to `ALL`) then
\*      calling `execute(&server)` or `into_parts()` lets a GET/HEAD execute
\*      a mutation (`NoMutationOverSafeMethod`, `SafePartsRestricted`).
\*    - Fixed (`Fixed = TRUE`): stores explicit `ExtractStage`:
\*      `Post | SafeDecoded | SafePendingCheck`. `execute` and `into_parts`
\*      re-apply `MethodKind::Safe.restrict(&mut request)` (matching
\*      `GraphQL::respond` after the context hook in `src/service.rs:489`).
\*
\* 2. `GraphQLResponse`:
\*    - As-is (`Fixed = FALSE`): two-track refusal via private
\*      `refused: Option<Failure>` alongside `pub response` and `pub format`:
\*      * Early refusal (`extract.rs:239`) sets `refused = Some(MutationOverGet)`
\*        and a plain `response` WITHOUT `OPERATION_NOT_ALLOWED_CODE`.
\*      * Late refusal (`extract.rs:245-247`) sets `refused = None` and a
\*        `response` WITH `OPERATION_NOT_ALLOWED_CODE`.
\*      Mutating `pub resp.response` on an early refusal leaves `refused`
\*      stale (`DataIs2xx`, `StatusMatchesResponse`, `RefusedBodyMatchesStatus`
\*      fail: HTTP 405 + Allow: POST with a `{"data":...}` body). Re-wrapping
\*      `GraphQLResponse::new(resp.response, resp.format)` silently drops
\*      `405` to `400` on an early refusal (`RewrapPreservesStatus`,
\*      `TwoTrackParity` fail).
\*    - Fixed (`Fixed = TRUE`): removes `refused: Option<Failure>`; early
\*      refusal constructs `response` with `OPERATION_NOT_ALLOWED_CODE` so
\*      `reply()`, `status()`, `content_format()`, and `IntoResponse` derive
\*      from the single source of truth `(&self.response, self.format)`.
\* 3. Execution timeouts (`Outcome::Timeout`, HTTP `504`, `application/graphql-response+json`)
\*    and custom `ResponseHeaders` / `protect_cache_control` (`response.rs:226-277`):
\*    - Transport-owned headers (`Content-Type`, `Allow`, `Content-Length`,
\*      `Content-Encoding`, `Transfer-Encoding`) are always protected.
\*    - `Cache-Control` is protected when `reply.cache_control().is_some()`
\*      (`apqRetry`, `notInList`), and custom `Cache-Control` (e.g. from
\*      `@cacheControl`) propagates otherwise (except canonical `405` refusals).
EXTENDS Naturals

CONSTANTS Fixed

VARIABLES
    phase,                 \* "extracted" | "parts" | "responded" | "sent"
    method,                \* real HTTP method: "safe" (GET/HEAD) | "post"
    reqStage,              \* as-is: "checked" | "pending"; fixed: "post" | "safeDecoded" | "safePendingCheck"
    allowedOps,            \* request.allowed_operations: "safe" | "all"
    carries,               \* "text" | "id"
    op,                    \* what the request resolves to: "query" | "mutation"
    persisted,             \* "builtin" (peekable) | "custom" (opaque to peek / APQ race)
    reqMutated,            \* handler called request_mut()
    viaParts,              \* request took into_parts() instead of execute()
    executedOp,            \* "none" | "query" | "mutation" | "refused"
    refusalTrack,          \* "none" | "early" | "late"
    respKind,              \* "none" | "data" | "requestError" | "apqRetry" | "notInList" | "timeout" | "opNotAllowed"
    respFormat,            \* "gql" | "json"
    refusedField,          \* private GraphQLResponse.refused: "none" | "mutationOverGet"
    customHeaders,         \* "none" | "cacheControl" | "all" (other + cacheControl + protected tamper attempt)
    respMutated,           \* handler mutated pub resp.response / resp.format
    rewrapped,             \* handler rebuilt GraphQLResponse::new(resp.response, resp.format)
    statusBeforeRewrap,    \* status() right before RewrapResponse
    status,                \* sent HTTP status (0 before sent)
    ctype,                 \* sent Content-Type
    allow,                 \* sent Allow header
    cache,                 \* sent Cache-Control: "none" | "noCache" | "custom"
    sentCustomOther,       \* valid custom non-protected header propagated
    sentProtectedTampered, \* transport-protected header overwritten by custom header
    bodyKind               \* sent body kind

vars == <<phase, method, reqStage, allowedOps, carries, op, persisted,
          reqMutated, viaParts, executedOp, refusalTrack, respKind, respFormat,
          refusedField, customHeaders, respMutated, rewrapped, statusBeforeRewrap,
          status, ctype, allow, cache, sentCustomOther, sentProtectedTampered,
          bodyKind>>

RespKinds == {"data", "requestError", "apqRetry", "notInList", "timeout", "opNotAllowed"}
ExecRespKinds == {"data", "requestError", "apqRetry", "notInList", "timeout"}

TypeOK ==
    /\ phase \in {"extracted", "parts", "responded", "sent"}
    /\ method \in {"safe", "post"}
    /\ reqStage \in (IF Fixed THEN {"post", "safeDecoded", "safePendingCheck"}
                              ELSE {"checked", "pending"})
    /\ allowedOps \in {"safe", "all"}
    /\ carries \in {"text", "id"}
    /\ op \in {"query", "mutation"}
    /\ persisted \in {"builtin", "custom"}
    /\ reqMutated \in BOOLEAN
    /\ viaParts \in BOOLEAN
    /\ executedOp \in {"none", "query", "mutation", "refused"}
    /\ refusalTrack \in {"none", "early", "late"}
    /\ respKind \in RespKinds \cup {"none"}
    /\ respFormat \in {"gql", "json"}
    /\ refusedField \in {"none", "mutationOverGet"}
    /\ customHeaders \in {"none", "cacheControl", "all"}
    /\ respMutated \in BOOLEAN
    /\ rewrapped \in BOOLEAN
    /\ statusBeforeRewrap \in {0, 200, 400, 405, 504}
    /\ status \in {0, 200, 400, 405, 504}
    /\ ctype \in {"none", "gql", "json"}
    /\ allow \in {"none", "POST"}
    /\ cache \in {"none", "noCache", "custom"}
    /\ sentCustomOther \in BOOLEAN
    /\ sentProtectedTampered \in BOOLEAN
    /\ bodyKind \in {"none", "data", "requestError", "apqRetry", "notInList", "timeout", "opNotAllowed", "refusalBody"}

\* Derived reply from Event::of_response(&self.response) (src/lifecycle.rs:365).
DerivedReply(rk) ==
    CASE rk = "opNotAllowed" -> "mutationOverGet"
      [] rk = "data"         -> "data"
      [] rk = "requestError" -> "noData"
      [] rk = "apqRetry"     -> "apqRetry"
      [] rk = "notInList"    -> "notInList"
      [] rk = "timeout"      -> "timeout"

\* Current GraphQLResponse::reply(&self) (src/response.rs:54-60).
CurrentReply ==
    IF refusedField = "mutationOverGet" THEN "mutationOverGet"
    ELSE DerivedReply(respKind)

ReplyStatus(r) ==
    CASE r = "mutationOverGet" -> 405
      [] r = "data"            -> 200
      [] r = "apqRetry"        -> 200
      [] r = "noData"          -> 400
      [] r = "notInList"       -> 400
      [] r = "timeout"         -> 504

ReplyFormat(r, f) ==
    IF r \in {"data", "apqRetry"} THEN f ELSE "gql"

ReplyAllow(r) ==
    IF r = "mutationOverGet" THEN "POST" ELSE "none"

ReplyCache(r) ==
    IF r \in {"apqRetry", "notInList"} THEN "noCache" ELSE "none"

\* State immediately after GraphQLRequest::from_request (src/extract.rs:413-483).
Init ==
    /\ phase = "extracted"
    /\ method \in {"safe", "post"}
    /\ carries \in {"text", "id"}
    /\ op \in {"query", "mutation"}
    /\ persisted \in {"builtin", "custom"}
    /\ respFormat \in {"gql", "json"}
    \* Inline GET mutations are already rejected in from_request (extract.rs:427).
    /\ ~(method = "safe" /\ carries = "text" /\ op = "mutation")
    /\ allowedOps = IF method = "safe" THEN "safe" ELSE "all"
    /\ reqStage = IF Fixed
                  THEN IF method = "post" THEN "post"
                       ELSE IF carries = "id" THEN "safePendingCheck"
                       ELSE "safeDecoded"
                  ELSE IF method = "safe" /\ carries = "id" THEN "pending"
                       ELSE "checked"
    /\ reqMutated = FALSE
    /\ viaParts = FALSE
    /\ executedOp = "none"
    /\ refusalTrack = "none"
    /\ respKind = "none"
    /\ refusedField = "none"
    /\ customHeaders = "none"
    /\ respMutated = FALSE
    /\ rewrapped = FALSE
    /\ statusBeforeRewrap = 0
    /\ status = 0
    /\ ctype = "none"
    /\ allow = "none"
    /\ cache = "none"
    /\ sentCustomOther = FALSE
    /\ sentProtectedTampered = FALSE
    /\ bodyKind = "none"

\* Handler uses `GraphQLRequest::request_mut()` (extract.rs:278-280) before
\* `execute` or `into_parts`: may replace `*req.request_mut() = Request::new(...)`
\* which resets `allowed_operations` to `OperationTypes::ALL`.
MutateRequest ==
    /\ phase = "extracted"
    /\ ~reqMutated
    /\ \E newAllowed \in {"safe", "all"},
          newCarries \in {"text", "id"},
          newOp \in {"query", "mutation"} :
         /\ allowedOps' = newAllowed
         /\ carries' = newCarries
         /\ op' = newOp
    /\ reqMutated' = TRUE
    /\ UNCHANGED <<phase, method, reqStage, persisted, viaParts, executedOp, refusalTrack,
                   respKind, respFormat, refusedField, customHeaders, respMutated, rewrapped,
                   statusBeforeRewrap, status, ctype, allow, cache, sentCustomOther,
                   sentProtectedTampered, bodyKind>>

\* `GraphQLRequest::execute(self, server)` (extract.rs:348-404).
Execute ==
    /\ phase = "extracted"
    /\ LET pendingCheck == reqStage \in {"pending", "safePendingCheck"}
           peekMutation == pendingCheck /\ (
               (carries = "text" /\ op = "mutation") \/
               (carries = "id" /\ persisted = "builtin" /\ op = "mutation")
           )
           effAllowed == IF Fixed /\ reqStage \in {"safeDecoded", "safePendingCheck"}
                         THEN "safe"
                         ELSE allowedOps
       IN
       IF peekMutation THEN
           /\ phase' = "responded"
           /\ executedOp' = "refused"
           /\ refusalTrack' = "early"
           /\ respKind' = IF Fixed THEN "opNotAllowed" ELSE "requestError"
           /\ refusedField' = IF Fixed THEN "none" ELSE "mutationOverGet"
           /\ customHeaders' = "none"
           /\ UNCHANGED allowedOps
       ELSE IF effAllowed = "safe" /\ op = "mutation" THEN
           /\ phase' = "responded"
           /\ allowedOps' = effAllowed
           /\ executedOp' = "refused"
           /\ refusalTrack' = "late"
           /\ respKind' = "opNotAllowed"
           /\ refusedField' = "none"
           /\ customHeaders' = "none"
       ELSE
           /\ \E rk \in ExecRespKinds, ch \in {"none", "cacheControl", "all"} :
                /\ (carries = "text" => rk \in {"data", "requestError", "timeout"})
                /\ respKind' = rk
                /\ customHeaders' = ch
           /\ phase' = "responded"
           /\ allowedOps' = effAllowed
           /\ executedOp' = op
           /\ refusalTrack' = "none"
           /\ refusedField' = "none"
    /\ UNCHANGED <<method, reqStage, carries, op, persisted, reqMutated, viaParts,
                   respFormat, respMutated, rewrapped, statusBeforeRewrap,
                   status, ctype, allow, cache, sentCustomOther,
                   sentProtectedTampered, bodyKind>>

\* `GraphQLRequest::into_parts(self)` (extract.rs:325-330).
IntoParts ==
    /\ phase = "extracted"
    /\ phase' = "parts"
    /\ viaParts' = TRUE
    /\ allowedOps' = IF Fixed /\ reqStage \in {"safeDecoded", "safePendingCheck"}
                     THEN "safe"
                     ELSE allowedOps
    /\ UNCHANGED <<method, reqStage, carries, op, persisted, reqMutated,
                   executedOp, refusalTrack, respKind, respFormat,
                   refusedField, customHeaders, respMutated, rewrapped,
                   statusBeforeRewrap, status, ctype, allow, cache,
                   sentCustomOther, sentProtectedTampered, bodyKind>>

\* Handler executes the parts from `into_parts()` and wraps in `GraphQLResponse::new`.
ExecuteParts ==
    /\ phase = "parts"
    /\ IF allowedOps = "safe" /\ op = "mutation" THEN
           /\ phase' = "responded"
           /\ executedOp' = "refused"
           /\ refusalTrack' = "late"
           /\ respKind' = "opNotAllowed"
           /\ refusedField' = "none"
           /\ customHeaders' = "none"
       ELSE
           /\ \E rk \in ExecRespKinds, ch \in {"none", "cacheControl", "all"} :
                /\ (carries = "text" => rk \in {"data", "requestError", "timeout"})
                /\ respKind' = rk
                /\ customHeaders' = ch
           /\ phase' = "responded"
           /\ executedOp' = op
           /\ refusalTrack' = "none"
           /\ refusedField' = "none"
    /\ UNCHANGED <<method, reqStage, allowedOps, carries, op, persisted,
                   reqMutated, viaParts, respFormat, respMutated, rewrapped,
                   statusBeforeRewrap, status, ctype, allow, cache,
                   sentCustomOther, sentProtectedTampered, bodyKind>>

\* Handler mutates `pub resp.response` (including `.headers`) or `pub resp.format`
\* (response.rs:39-44). Private `refused` field stays untouched!
MutateResponse ==
    /\ phase = "responded"
    /\ ~respMutated
    /\ ~rewrapped
    /\ \E rk \in RespKinds, f \in {"gql", "json"}, ch \in {"none", "cacheControl", "all"} :
         /\ respKind' = rk
         /\ respFormat' = f
         /\ customHeaders' = ch
    /\ respMutated' = TRUE
    /\ UNCHANGED <<phase, method, reqStage, allowedOps, carries, op, persisted,
                   reqMutated, viaParts, executedOp, refusalTrack, refusedField,
                   rewrapped, statusBeforeRewrap, status, ctype, allow, cache,
                   sentCustomOther, sentProtectedTampered, bodyKind>>

\* Handler rebuilds `GraphQLResponse::new(resp.response, resp.format)`
\* (response.rs:48-50), dropping private `refused` while preserving `response.headers`.
RewrapResponse ==
    /\ phase = "responded"
    /\ ~rewrapped
    /\ ~respMutated
    /\ statusBeforeRewrap' = ReplyStatus(CurrentReply)
    /\ refusedField' = "none"
    /\ rewrapped' = TRUE
    /\ UNCHANGED <<phase, method, reqStage, allowedOps, carries, op, persisted,
                   reqMutated, viaParts, executedOp, refusalTrack, respKind, respFormat,
                   customHeaders, respMutated, status, ctype, allow, cache,
                   sentCustomOther, sentProtectedTampered, bodyKind>>

\* `IntoResponse for GraphQLResponse` (response.rs:75-87, 212-277).
SendResponse ==
    /\ phase = "responded"
    /\ LET r == CurrentReply
           protectCache == ReplyCache(r) /= "none"
       IN
       /\ status' = ReplyStatus(r)
       /\ ctype' = ReplyFormat(r, respFormat)
       /\ allow' = ReplyAllow(r)
       /\ IF r = "mutationOverGet" THEN
              \* Canonical 405 rejection (`mutation_over_get().into_response()`):
              \* does not apply custom `response.headers`.
              /\ cache' = "none"
              /\ sentCustomOther' = FALSE
              /\ sentProtectedTampered' = FALSE
          ELSE
              \* `reply_response` + `apply_response_headers(..., protect_cache_control)`:
              \* transport-owned headers are always skipped; `Cache-Control` is
              \* skipped when `protectCache` holds (persisted errors).
              /\ cache' = IF protectCache THEN "noCache"
                          ELSE IF customHeaders \in {"cacheControl", "all"} THEN "custom"
                          ELSE "none"
              /\ sentCustomOther' = (customHeaders = "all")
              /\ sentProtectedTampered' = FALSE
       /\ bodyKind' =
            IF r = "mutationOverGet" /\ refusedField = "none"
            THEN "refusalBody"
            ELSE IF r = "mutationOverGet" /\ refusedField = "mutationOverGet"
            THEN IF ~respMutated THEN "refusalBody" ELSE respKind
            ELSE respKind
    /\ phase' = "sent"
    /\ UNCHANGED <<method, reqStage, allowedOps, carries, op, persisted,
                   reqMutated, viaParts, executedOp, refusalTrack, respKind, respFormat,
                   refusedField, customHeaders, respMutated, rewrapped, statusBeforeRewrap>>

Terminated == phase = "sent" /\ UNCHANGED vars

Next == MutateRequest \/ Execute \/ IntoParts \/ ExecuteParts
        \/ MutateResponse \/ RewrapResponse \/ SendResponse \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

\* §4.3: GET and HEAD must never execute a mutation, even if the handler
\* called `request_mut()` before `execute()` or `into_parts()`.
NoMutationOverSafeMethod ==
    (method = "safe") => executedOp /= "mutation"

\* `into_parts()` preserves the GET/HEAD operation restriction on the returned
\* `Request` even after `request_mut()`.
SafePartsRestricted ==
    (phase = "parts" /\ method = "safe") => allowedOps = "safe"

\* `GraphQLResponse::status()` and `content_format()` always agree with the
\* current `pub response` and `pub format` (no stale shadow `refused` field).
StatusMatchesResponse ==
    (phase \in {"responded", "sent"}) => CurrentReply = DerivedReply(respKind)

\* Early refusal and late refusal produce the same `respKind` shape.
TwoTrackParity ==
    (phase = "responded" /\ ~respMutated /\ refusalTrack \in {"early", "late"})
        => respKind = "opNotAllowed"

\* Re-wrapping `GraphQLResponse::new(resp.response, resp.format)` preserves
\* the HTTP status (an early refusal is never silently downgraded from 405 to 400).
RewrapPreservesStatus ==
    (rewrapped /\ phase \in {"responded", "sent"})
        => ReplyStatus(CurrentReply) = statusBeforeRewrap

\* §5.4 / §5.1 on the emitted HTTP response.
DataIs2xx ==
    (phase = "sent" /\ bodyKind = "data") => (status = 200 /\ allow = "none" /\ ctype = respFormat)

RequestErrorIs400 ==
    (phase = "sent" /\ bodyKind = "requestError") => (status = 400 /\ allow = "none" /\ ctype = "gql")

TimeoutIs504 ==
    (phase = "sent" /\ bodyKind = "timeout") => (status = 504 /\ allow = "none" /\ ctype = "gql")

AllowIff405 ==
    (phase = "sent") => ((status = 405) <=> (allow = "POST"))

RefusedBodyMatchesStatus ==
    (phase = "sent") => ((status = 405) <=> (bodyKind = "refusalBody"))

TransportHeadersProtected ==
    (phase = "sent") => ~sentProtectedTampered

PersistedCacheControlProtected ==
    (phase = "sent" /\ bodyKind \in {"apqRetry", "notInList"}) => cache = "noCache"

CustomCacheControlHonoredWhenUnprotected ==
    (phase = "sent" /\ status /= 405 /\ bodyKind \notin {"apqRetry", "notInList"}
     /\ customHeaders \in {"cacheControl", "all"}) => cache = "custom"

NoStaleRefusedField ==
    Fixed => refusedField = "none"

-----------------------------------------------------------------------------
\* Reachability probes (each MUST be violated / REACHABLE)

ProbePostMutation == ~(phase = "sent" /\ method = "post" /\ executedOp = "mutation" /\ status = 200)
ProbeSafeDecodedQuery == ~(phase = "sent" /\ method = "safe" /\ carries = "text" /\ executedOp = "query" /\ status = 200)
ProbeSafeDecodedMutatedRefused ==
    ~(phase = "sent" /\ method = "safe" /\ ~viaParts /\ reqMutated /\ executedOp = "refused" /\ refusalTrack = "late" /\ status = 405)
ProbeRewrappedEarlyRefusal ==
    ~(phase = "sent" /\ refusalTrack = "early" /\ rewrapped /\ status = 405 /\ bodyKind = "refusalBody")
ProbeSafePendingEarlyRefused ==
    ~(phase = "sent" /\ method = "safe" /\ refusalTrack = "early" /\ ~rewrapped /\ ~respMutated /\ status = 405 /\ bodyKind = "refusalBody")
ProbeSafePendingLateRefused ==
    ~(phase = "sent" /\ method = "safe" /\ ~viaParts /\ ~reqMutated /\ refusalTrack = "late" /\ status = 405 /\ bodyKind = "refusalBody")
ProbeIntoPartsSafeRefused ==
    ~(phase = "sent" /\ method = "safe" /\ viaParts /\ reqMutated /\ refusalTrack = "late" /\ status = 405)
ProbeMutatedRefusalToData ==
    ~(phase = "sent" /\ refusalTrack = "early" /\ respMutated /\ bodyKind = "data" /\ status = 200)
ProbeMutatedDataToRefusal ==
    ~(phase = "sent" /\ executedOp = "query" /\ respMutated /\ status = 405 /\ bodyKind = "refusalBody")
ProbeApqRetry ==
    ~(phase = "sent" /\ bodyKind = "apqRetry" /\ status = 200 /\ cache = "noCache")
ProbeNotInList ==
    ~(phase = "sent" /\ bodyKind = "notInList" /\ status = 400 /\ cache = "noCache")
ProbeTimeout ==
    ~(phase = "sent" /\ bodyKind = "timeout" /\ status = 504 /\ ctype = "gql")
ProbeCustomCacheControl ==
    ~(phase = "sent" /\ bodyKind = "data" /\ cache = "custom" /\ sentCustomOther)
ProbeProtectedCacheControlOnApq ==
    ~(phase = "sent" /\ bodyKind = "apqRetry" /\ customHeaders = "all" /\ cache = "noCache" /\ sentCustomOther)
ProbeProtectedCacheControlOnNotInList ==
    ~(phase = "sent" /\ bodyKind = "notInList" /\ customHeaders = "all" /\ cache = "noCache" /\ sentCustomOther)
ProbeTimeoutWithCustomHeaders ==
    ~(phase = "sent" /\ bodyKind = "timeout" /\ customHeaders = "all" /\ status = 504 /\ sentCustomOther)
=============================================================================
