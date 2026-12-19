----------------------------- MODULE Negotiation -----------------------------
\* Decision table for the response media type: `negotiate` in
\* src/lifecycle.rs (also behind ResponseFormat::negotiate). One scan of
\* every `Accept` header computes, per media type, the match of the most
\* specific range (RFC 9110 §12.5.1: "the most specific reference has
\* precedence"), as <<q, specificity>> with specificity 3 = exact,
\* 2 = `type/*`, 1 = `*/*`, 0 = no range matches; `decide` then picks one of
\*   "page"  the GraphiQL page (feature `graphiql`)
\*   "sse"   an event stream (GraphQL over SSE, feature `sse`)
\*   "multipart" a multipart/mixed response (incremental delivery over HTTP)
\*   "gql"   application/graphql-response+json
\*   "json"  application/json
\*   "none"  406 Not Acceptable
\*
\* An Accept header is abstracted to which of seven ranges it lists and with
\* which q (-1 = not listed; 0, 1, 2 = qualities in increasing order):
\*   gqlR    application/graphql-response+json
\*   jsonR   application/json
\*   appR    application/*
\*   anyR    */*
\*   htmlR   text/html
\*   sseR    text/event-stream
\*   mixedR  multipart/mixed
\*   other   any range matching none of the types (e.g. application/xml)
\* A range whose charset is not UTF-8 counts as q = 0 (format.rs MediaRange).
\* `candidate` is whether the page may be served at all: the page is on, the
\* method is GET or HEAD, and the decoded query string has no `query`.
\* `sseOn` is whether event streams may be served (feature `sse` and
\* GraphQL::sse(true); the GraphQLRequest extractor never streams).
\* `mixedOn` is whether multipart responses may be served
\* (GraphQL::multipart(true); never for the extractor).
\* Pinned row by row by lifecycle::tests::negotiation_agrees_with_the_model,
\* which builds a real header for each of the 2 x 4^7 x 8 rows.
EXTENDS Integers

QR == -1..2

VARIABLES gqlR, jsonR, appR, anyR, htmlR, sseR, mixedR, other, candidate, sseOn, mixedOn,
          choice

vars == <<gqlR, jsonR, appR, anyR, htmlR, sseR, mixedR, other, candidate, sseOn, mixedOn,
          choice>>

\* The match for a type with an exact range `exact` under `top/*` = `top`.
Match(exact, top) ==
    IF exact >= 0 THEN <<exact, 3>>
    ELSE IF top >= 0 THEN <<top, 2>>
    ELSE IF anyR >= 0 THEN <<anyR, 1>>
    ELSE <<0, 0>>

Gql == Match(gqlR, appR)
Json == Match(jsonR, appR)
SeenAny == gqlR >= 0 \/ jsonR >= 0 \/ appR >= 0 \/ anyR >= 0 \/ htmlR >= 0 \/ sseR >= 0
           \/ mixedR >= 0 \/ other
\* The event stream's quality: only an exact text/event-stream range counts
\* (text/* and */* never select a stream), and only when streams are on.
SseQ == IF sseOn /\ sseR > 0 THEN sseR ELSE 0
\* The multipart response's quality: likewise only an exact multipart/mixed.
MixedQ == IF mixedOn /\ mixedR > 0 THEN mixedR ELSE 0

Greater(a, b) == a[1] > b[1] \/ (a[1] = b[1] /\ a[2] > b[2])

\* lifecycle.rs decide_format: no Accept -> json (the draft lets the server
\* choose, §4.2 Note); neither acceptable -> none; the higher <<q, specificity>>
\* wins; on a tie, two exact ranges prefer graphql-response+json and two
\* wildcards application/json (what legacy clients sending */* expect).
Format ==
    IF ~SeenAny THEN "json"
    ELSE IF Gql[1] = 0 /\ Json[1] = 0 THEN "none"
    ELSE IF Greater(Gql, Json) THEN "gql"
    ELSE IF Greater(Json, Gql) THEN "json"
    ELSE IF Gql[2] = 3 THEN "gql" ELSE "json"

\* lifecycle.rs decide: the page needs an explicit text/html with q > 0 at
\* least as high as both GraphQL types and both streams (a tie goes to the
\* page, as browsers list text/html first); then the event stream, at least
\* as high as both GraphQL types and multipart (a tie goes to the stream: the
\* client can read it, and it is the only delivery of a subscription); then
\* multipart, at least as high as both GraphQL types (a tie goes to it: the
\* client lists it to receive @defer / @stream payloads).
Page == candidate /\ htmlR > 0 /\ htmlR >= Gql[1] /\ htmlR >= Json[1] /\ htmlR >= SseQ
        /\ htmlR >= MixedQ
Stream == SseQ > 0 /\ SseQ >= Gql[1] /\ SseQ >= Json[1] /\ SseQ >= MixedQ
Multipart == MixedQ > 0 /\ MixedQ >= Gql[1] /\ MixedQ >= Json[1]

Decide == IF Page THEN "page" ELSE IF Stream THEN "sse" ELSE IF Multipart THEN "multipart"
          ELSE Format

Init ==
    /\ gqlR \in QR /\ jsonR \in QR /\ appR \in QR /\ anyR \in QR /\ htmlR \in QR
    /\ sseR \in QR /\ mixedR \in QR
    /\ other \in BOOLEAN /\ candidate \in BOOLEAN /\ sseOn \in BOOLEAN /\ mixedOn \in BOOLEAN
    /\ choice = Decide

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties.
QOf(c) == CASE c = "gql" -> Gql[1] [] c = "json" -> Json[1] [] c = "sse" -> SseQ
           [] c = "multipart" -> MixedQ [] OTHER -> htmlR
MaxQ == IF Gql[1] > Json[1] THEN Gql[1] ELSE Json[1]
\* Over every type the server can send here (the page aside).
MaxStreamQ == IF SseQ > MixedQ THEN SseQ ELSE MixedQ
MaxAllQ == IF MaxStreamQ > MaxQ THEN MaxStreamQ ELSE MaxQ

TypeOK == choice \in {"page", "sse", "multipart", "gql", "json", "none"}
\* §5.1 "attempt to encode the response in the highest priority media type
\* listed that is supported by the server".
Chosen == {"gql", "json", "page", "sse", "multipart"}
ChoiceIsAcceptable == (SeenAny /\ choice \in Chosen) => QOf(choice) > 0
ChoiceIsHighest == (SeenAny /\ choice \in Chosen) => QOf(choice) >= MaxAllQ
PageRespectsAccept == choice = "page" => (htmlR > 0 /\ htmlR >= MaxAllQ)
PageOnlyForCandidates == choice = "page" => candidate
\* A stream only for a client that listed text/event-stream itself, and
\* only when streams are on: clients sending */* keep their JSON.
StreamOnlyWhenListed == choice = "sse" => (sseOn /\ sseR > 0)
\* The same for multipart: */* and multipart/* never select it.
MultipartOnlyWhenListed == choice = "multipart" => (mixedOn /\ mixedR > 0)
\* §5.1: 406 only when nothing supported is acceptable.
NoneIffNothingAcceptable ==
    (choice = "none") <=> (SeenAny /\ MaxAllQ = 0 /\ ~Page)
NoAcceptIsJson == ~SeenAny => choice = "json"
\* RFC 9110 §12.5.1: an exact range overrides a wildcard for that type, so
\* `*/*, application/json;q=0` does not accept application/json.
SpecificRangeDecides == (jsonR = 0 /\ SeenAny) => choice /= "json"

ProbePage == choice /= "page"
ProbeSse == choice /= "sse"
ProbeSseLoses == ~(sseOn /\ sseR > 0 /\ choice \in {"gql", "json"})
ProbeMultipart == choice /= "multipart"
ProbeMultipartLosesToSse == ~(MixedQ > 0 /\ choice = "sse")
ProbeGql == choice /= "gql"
ProbeJson == ~(SeenAny /\ choice = "json")
ProbeNone == choice /= "none"
ProbeWildcardTie == ~(choice = "json" /\ Gql = Json /\ Gql[2] = 1)
ProbeHtmlLoses == ~(candidate /\ htmlR > 0 /\ choice \in {"gql", "json"})
=============================================================================
