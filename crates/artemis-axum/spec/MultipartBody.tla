---------------------------- MODULE MultipartBody ----------------------------
\* Model of one `multipart/mixed` incremental delivery response body
\* (src/multipart.rs), after the HTTP request lifecycle (HttpRequest.tla)
\* reached Reply::Multipart: the `200` status and headers are sent, then the
\* body is one `Stage`, moved only by `transition(stage, event)`:
\*   Streaming --Payload-->  Streaming   writes a part (`\r\n---\r\n`, the
\*                                       part's `Content-Type`, the JSON)
\*   Streaming --Ended-->    Done        writes the close delimiter
\*                                       `\r\n-----\r\n`, drops the stream
\*   Streaming --Shutdown--> Done        the same, when the server's Shutdown
\*                                       was triggered
\*   Streaming --Dropped-->  Aborted     the client went away
\*   Done --Dropped--> Done
\* Pinned by multipart::tests::transition_table_is_pinned (every pair of
\* the 3 x 4 table).
\*
\* The body is polled by hyper only when it can take another frame. The
\* response stream (Server::execute_incremental's) yields the initial
\* payload, subsequent payloads (`hasNext: true`), a last payload
\* (`hasNext: false`) and then ends; it may instead be pending (the next
\* deferred result is not ready, possibly forever: an endless `@stream`),
\* or panic, which the body turns into one last part carrying an error (the
\* stream is gone after a panic). The client may disconnect at any point,
\* dropping the body: before the first part, between parts, after the
\* close delimiter.
\*
\* The body checks the shutdown signal before the response stream
\* unconditionally, like the SSE body (SseResponse.tla).
\*
\* Checked:
\*   CloseIsLast       the close delimiter is written at most once, and
\*                     nothing after it.
\*   DoneIsClosed      a body that ended (normally, after a panic or on
\*                     shutdown) wrote the close delimiter last.
\*   NeverBoth         an aborted body never wrote the close delimiter.
\*   EndDropsStream    Done and Aborted hold no response stream (all
\*                     pending deferred / streamed work is dropped with it).
\*   PullsBounded      the stream is pulled only when the body is polled
\*                     (one frame per poll: no buffering ahead of hyper).
\*   NothingAfterLast  no part follows the payload with `hasNext: false`;
\*                     the close delimiter does, on the next poll.
\*   FirstIsInitial    the first part is the initial payload (`data`).
\*   ShutdownEnds      once the Shutdown is triggered, a body that hyper
\*                     polls ends.
\*
\* The buffer (PR #42, `part_into`). Each part is written into the body's
\* `BytesMut` and split off as a frozen frame that shares the buffer's
\* allocation (a "slab"); the consumer (hyper, `BodyExt::collect`, an
\* HTTP/2 pipeline) may keep any frame for as long as it likes. Before a
\* part, when the buffer is too short (`capacity < needed`):
\*   Reclaim   `try_reclaim(needed)` succeeds when the body is the only
\*             owner of its allocation (no frame of that slab is kept) and
\*             the allocation is big enough: the part is written from the
\*             start of the slab again (`epoch` counts these rewinds);
\*   NewSlab   otherwise `reserve` allocates a new slab (exactly `needed`
\*             for the first two parts, at least 4 KiB after them); the old
\*             slab lives on in the frames that keep it.
\* A part longer than the hint grows the buffer while it is written
\* (`extend_from_slice` reserves): the same two outcomes, decided by
\* `bytes` the same way. When the buffer is long enough the part goes into
\* its spare capacity, past every frame split off before. Close writes the
\* static delimiter and drops the buffer (`self.buf = BytesMut::new()`);
\* Drop drops it with the body. `ReclaimChecksRefs = FALSE`
\* (MultipartBodyNoRefCheck.cfg) is a reclaim that ignores kept frames,
\* which safe Rust cannot write: it violates `FramesIntact`, showing the
\* invariant can fail.
\*   FramesIntact      a frame the consumer keeps is never rewritten: its
\*                     slab was not rewound after it was split off.
\*   EndReleasesBuffer a finished or aborted body holds no slab (kept
\*                     frames still hold theirs).
EXTENDS Naturals, Sequences

CONSTANTS MaxParts, ReclaimChecksRefs

VARIABLES stage, written, streamAlive, yielded, polls, shutdown, lastSeen,
          slab, nslabs, epoch, frames, room

vars == <<stage, written, streamAlive, yielded, polls, shutdown, lastSeen,
          slab, nslabs, epoch, frames, room>>
bufVars == <<slab, nslabs, epoch, frames, room>>
Slabs == 1..(2 * MaxParts + 2)

\* "initial_last": the single, complete result (no active directive, or
\* nothing was pending after the initial result).
Writes == {"initial", "initial_last", "subsequent", "last", "error", "close"}

TypeOK ==
    /\ stage \in {"streaming", "done", "aborted"}
    /\ written \in Seq(Writes)
    /\ streamAlive \in BOOLEAN
    /\ yielded \in 0..MaxParts
    /\ polls \in Nat
    /\ shutdown \in BOOLEAN
    /\ lastSeen \in BOOLEAN
    /\ slab \in 0..(2 * MaxParts + 2) /\ nslabs \in 0..(2 * MaxParts + 2)
    /\ epoch \in [Slabs -> 0..(2 * MaxParts + 2)]
    /\ frames \in Seq([s : Slabs, e : 0..(2 * MaxParts + 2), kept : BOOLEAN])
    /\ room \in BOOLEAN

Init ==
    /\ stage = "streaming" /\ written = << >> /\ streamAlive = TRUE
    /\ yielded = 0 /\ polls = 0 /\ shutdown = FALSE /\ lastSeen = FALSE
    /\ slab = 0 /\ nslabs = 0 /\ epoch = [x \in Slabs |-> 0] /\ frames = << >>
    /\ room = FALSE

Write(st, w) == stage' = st /\ written' = Append(written, w)

\* The body is the only owner of slab `x`: no kept frame shares it.
Unique(x) == ReclaimChecksRefs => \A i \in 1..Len(frames) : ~(frames[i].kept /\ frames[i].s = x)

\* Make room for (more of) a part, from buffer state `b` (its slab, the
\* number of slabs so far, the rewinds): "stay" (it fits), "reclaim" (a
\* rewind of the current slab, only when the body owns it alone; whether
\* the slab is big enough is up to the sizes, so "new" is always possible)
\* or "new" (a new slab).
Grow(b, c) ==
    CASE c = "stay" -> b
      [] c = "reclaim" -> [b EXCEPT !.ep = [b.ep EXCEPT ![b.sl] = @ + 1]]
      [] c = "new" -> [b EXCEPT !.sl = b.n + 1, !.n = b.n + 1]
CanGrow(b, c) == c = "reclaim" => b.sl > 0 /\ Unique(b.sl)

\* `part_into`: room for the part (the spare capacity, or a rewind or a
\* new slab), maybe one more of those while it is written, then the frame
\* is split off and handed to the consumer, which keeps it or not.
\* Whether room is left for the next part is up to the sizes.
WritePart ==
    \E c1 \in (IF room /\ slab > 0 THEN {"stay"} ELSE {"reclaim", "new"}) :
    \E c2 \in {"stay", "reclaim", "new"} :
    \E kept \in BOOLEAN, left \in BOOLEAN :
        LET b0 == [sl |-> slab, n |-> nslabs, ep |-> epoch]
            b1 == Grow(b0, c1)
            b2 == Grow(b1, c2)
        IN /\ CanGrow(b0, c1) /\ CanGrow(b1, c2)
           /\ b2.n <= 2 * MaxParts + 2
           /\ slab' = b2.sl /\ nslabs' = b2.n /\ epoch' = b2.ep
           /\ frames' = Append(frames, [s |-> b2.sl, e |-> b2.ep[b2.sl], kept |-> kept])
           /\ room' = left

\* The consumer lets go of a frame it kept.
Release ==
    /\ \E i \in 1..Len(frames) :
          /\ frames[i].kept
          /\ frames' = [frames EXCEPT ![i].kept = FALSE]
    /\ UNCHANGED <<stage, written, streamAlive, yielded, polls, shutdown, lastSeen, slab, nslabs, epoch, room>>

\* Close and Drop release the body's buffer.
DropBuffer == slab' = 0 /\ room' = FALSE /\ UNCHANGED <<nslabs, epoch, frames>>

\* One poll of the body by hyper: the stream's outcome. With the fix, the
\* shutdown signal is checked first (PollShutdown).
Poll ==
    /\ stage = "streaming"
    /\ ~shutdown
    /\ Len(written) < MaxParts + 2
    /\ polls' = polls + 1
    /\ UNCHANGED shutdown
    /\ \/ /\ streamAlive /\ ~lastSeen /\ yielded < MaxParts     \* a payload
          /\ \E kind \in IF yielded = 0 THEN {"initial", "initial_last"} ELSE {"subsequent", "last"} :
                /\ Write("streaming", kind)
                /\ lastSeen' = (kind \in {"last", "initial_last"})
          /\ yielded' = yielded + 1
          /\ UNCHANGED streamAlive
          /\ WritePart
       \/ /\ streamAlive /\ lastSeen                         \* ended
          /\ Write("done", "close")
          /\ streamAlive' = FALSE
          /\ UNCHANGED <<yielded, lastSeen>>
          /\ DropBuffer
       \/ /\ streamAlive /\ ~lastSeen                        \* panicked
          /\ Write("streaming", "error")
          /\ streamAlive' = FALSE
          /\ UNCHANGED <<yielded, lastSeen>>
          /\ WritePart
       \/ /\ ~streamAlive                                    \* after a panic: None
          /\ Write("done", "close")
          /\ UNCHANGED <<streamAlive, yielded, lastSeen>>
          /\ DropBuffer

\* Pending: nothing is written; the stream keeps the waker. Modelled as the
\* absence of a step (a source that never produces never enables Poll's
\* payload branch: hyper just waits). See ShutdownEnds.

PollShutdown ==
    /\ stage = "streaming" /\ shutdown
    /\ polls' = polls + 1
    /\ Write("done", "close")
    /\ streamAlive' = FALSE
    /\ UNCHANGED <<yielded, shutdown, lastSeen>>
    /\ DropBuffer

Trigger == ~shutdown /\ shutdown' = TRUE /\ UNCHANGED <<stage, written, streamAlive, yielded, polls, lastSeen>>
           /\ UNCHANGED bufVars

Drop ==
    /\ stage /= "aborted"
    /\ stage' = IF stage = "done" THEN "done" ELSE "aborted"
    /\ streamAlive' = FALSE
    /\ UNCHANGED <<written, yielded, polls, shutdown, lastSeen>>
    /\ DropBuffer

\* The source may stop producing for ever (an endless deferred field or
\* stream): Poll is not fair; only the shutdown poll is (hyper polls a body
\* whose waker fired, and the Shutdown wakes it).
Next == Poll \/ PollShutdown \/ Trigger \/ Drop \/ Release \/ (stage \in {"done", "aborted"} /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(PollShutdown)

-----------------------------------------------------------------------------
Last == IF written = << >> THEN "none" ELSE written[Len(written)]
Count(w) == Len(SelectSeq(written, LAMBDA x : x = w))

CloseIsLast == Count("close") <= 1 /\ (Count("close") = 1 => Last = "close")
DoneIsClosed == stage = "done" => Last = "close"
NeverBoth == ~(stage = "aborted" /\ Count("close") = 1)
EndDropsStream == stage \in {"done", "aborted"} => ~streamAlive
PullsBounded == Len(written) <= polls
NothingAfterLast ==
    \A i \in 1..Len(written) : written[i] \in {"last", "initial_last"} =>
        \A j \in (i + 1)..Len(written) : written[j] = "close"
FirstIsInitial ==
    \A i \in 1..Len(written) : written[i] \in {"initial", "initial_last"} <=> i = 1 /\ written[1] \notin {"error", "close"}

ShutdownEnds == (shutdown /\ stage = "streaming") ~> stage \in {"done", "aborted"}

FramesIntact == \A i \in 1..Len(frames) : frames[i].kept => epoch[frames[i].s] = frames[i].e
EndReleasesBuffer == stage \in {"done", "aborted"} => slab = 0

ProbeClosedNormally == ~(stage = "done" /\ Count("last") = 1)
ProbeSinglePart == ~(stage = "done" /\ written = <<"initial_last", "close">>)
ProbeClosedOnShutdown == ~(stage = "done" /\ shutdown /\ Count("last") = 0 /\ Count("error") = 0)
ProbePanicPart == ~(stage = "done" /\ Count("error") = 1)
ProbeAbortedMidStream == ~(stage = "aborted" /\ Count("subsequent") > 0)
ProbeAbortedBeforeFirst == ~(stage = "aborted" /\ written = << >>)
\* A slab rewound (reclaimed) after a frame on it was let go.
ProbeReclaimed == \A x \in Slabs : epoch[x] = 0
\* A new slab while a kept frame holds the previous one.
ProbeSlabWhileKept == ~(\E i \in 1..Len(frames) : frames[i].kept /\ frames[i].s /= slab /\ slab > 0)
\* The body finished while the consumer still keeps a frame.
ProbeKeptAfterClose == ~(stage = "done" /\ \E i \in 1..Len(frames) : frames[i].kept)
=============================================================================
