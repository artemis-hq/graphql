---------------------------- MODULE SseResponse ----------------------------
\* Model of one GraphQL-over-SSE response body (src/sse.rs), after the HTTP
\* request lifecycle (HttpRequest.tla) reached Reply::EventStream: the body
\* is one `Stage`, moved only by `transition(stage, event)`:
\*   Opening  --Polled-->    Streaming   writes the opening `:` comment
\*   Streaming --Response--> Streaming   writes `event: next`
\*   Streaming --KeepAlive--> Streaming  writes a `:` comment
\*   Streaming --Ended-->    Done        writes `event: complete`
\*   Streaming --Shutdown--> Done        writes `event: complete`
\*   Opening | Streaming --Dropped--> Aborted   (the client went away)
\*   Done --Dropped--> Done
\* Pinned by sse::tests::transition_agrees_with_the_model_on_every_pair.
\*
\* The body is polled by the HTTP connection only when it can take more
\* (hyper polls a body frame by frame); the response stream yields a
\* response, ends (or panics, which ends it after one error response), or
\* is pending, in which case the keep-alive interval may tick; the client
\* may disconnect at any time, dropping the body. "GraphQL over SSE" is the
\* graphql-sse protocol. Checked:
\*   CompleteIsLast   nothing is written after `complete`, and `complete`
\*                    is written at most once.
\*   NextNeedsOpen    every `next` follows the opening comment.
\*   AbortDropsSource after a drop the response stream (and source) is gone.
\*   DoneIsComplete   a body that ended normally wrote `complete` last
\*                    (EventSource listeners need it; GraphQL over SSE
\*                    "complete" event).
\*   PullsBounded     the source is pulled only when the body is polled:
\*                    each poll writes at most one event.
\*   ShutdownEnds     once the server's Shutdown is triggered, a body that
\*                    is polled ends (`complete`) even if its source never
\*                    does, so a graceful shutdown waiting for in-flight
\*                    responses finishes.
EXTENDS Naturals, Sequences

CONSTANTS MaxEvents

VARIABLES stage, written, sourceAlive, pulled, polls, shutdown

vars == <<stage, written, sourceAlive, pulled, polls, shutdown>>

Stages == {"opening", "streaming", "done", "aborted"}
Writes == {"comment", "next", "complete"}

TypeOK ==
    /\ stage \in Stages
    /\ written \in Seq(Writes)
    /\ sourceAlive \in BOOLEAN
    /\ pulled \in 0..MaxEvents
    /\ polls \in Nat
    /\ shutdown \in BOOLEAN

Init ==
    /\ stage = "opening" /\ written = << >> /\ sourceAlive = TRUE
    /\ pulled = 0 /\ polls = 0 /\ shutdown = FALSE

Emit(st, w) == stage' = st /\ written' = Append(written, w)

\* One poll of the body by the HTTP connection. While streaming, the
\* shutdown signal is checked before the response stream (PollShutdown).
\* The length bound stands for a source that never ends.
Poll ==
    /\ stage \in {"opening", "streaming"}
    /\ stage = "streaming" => ~shutdown
    /\ Len(written) < MaxEvents + 4
    /\ UNCHANGED shutdown
    /\ polls' = polls + 1
    /\ \/ /\ stage = "opening"
          /\ Emit("streaming", "comment")
          /\ UNCHANGED <<sourceAlive, pulled>>
       \/ /\ stage = "streaming" /\ pulled < MaxEvents     \* a response
          /\ Emit("streaming", "next")
          /\ pulled' = pulled + 1
          /\ UNCHANGED sourceAlive
       \/ /\ stage = "streaming"                           \* ended / panicked
          /\ Emit("done", "complete")
          /\ sourceAlive' = FALSE
          /\ UNCHANGED pulled
       \/ /\ stage = "streaming"                           \* pending, tick
          /\ Emit("streaming", "comment")
          /\ UNCHANGED <<sourceAlive, pulled>>

PollShutdown ==
    /\ stage = "streaming" /\ shutdown
    /\ polls' = polls + 1
    /\ Emit("done", "complete")
    /\ sourceAlive' = FALSE
    /\ UNCHANGED <<pulled, shutdown>>

\* The server's Shutdown is triggered (at any time).
Trigger == ~shutdown /\ shutdown' = TRUE /\ UNCHANGED <<stage, written, sourceAlive, pulled, polls>>

\* The client disconnects: the body (and the response stream in it) is
\* dropped.
Drop ==
    /\ stage /= "aborted"
    /\ stage' = IF stage = "done" THEN "done" ELSE "aborted"
    /\ sourceAlive' = FALSE
    /\ UNCHANGED <<written, pulled, polls, shutdown>>

Next == Poll \/ PollShutdown \/ Trigger \/ Drop \/ (stage \in {"done", "aborted"} /\ UNCHANGED vars)
\* hyper keeps polling a body it can write.
Spec == Init /\ [][Next]_vars /\ WF_vars(Poll \/ PollShutdown)

-----------------------------------------------------------------------------
Last == IF written = << >> THEN "none" ELSE written[Len(written)]
Count(w) == Len(SelectSeq(written, LAMBDA x : x = w))

CompleteIsLast == Count("complete") <= 1 /\ (Count("complete") = 1 => Last = "complete")
NextNeedsOpen == \A i \in 1..Len(written) : written[i] = "next" => (i > 1 /\ written[1] = "comment")
AbortDropsSource == stage \in {"aborted", "done"} => ~sourceAlive
DoneIsComplete == stage = "done" => Last = "complete"
PullsBounded == pulled <= polls
NeverBoth == ~(stage = "aborted" /\ Count("complete") = 1)

ShutdownEnds == (shutdown /\ stage \in {"opening", "streaming"}) ~> stage \in {"done", "aborted"}

ProbeDone == stage /= "done"
ProbeShutdownComplete == ~(stage = "done" /\ shutdown /\ pulled > 0)
ProbeAborted == ~(stage = "aborted" /\ pulled > 0)
ProbeKeepAlive == ~(\E i \in 2..Len(written) : written[i] = "comment")
=============================================================================
