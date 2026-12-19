----------------------------- MODULE WsOpTable -----------------------------
\* Independent model of how the WebSocket connection task finds and polls
\* its operations (src/ws/connection.rs since PR #38): `OpTable` (Empty /
\* One / Many), `MultiOps` (slots, LIFO free list, `active`, the lazy
\* `id -> slot` index above `ID_INDEX_THRESHOLD`, `local_ready`), the
\* per-slot `OpWaker` (`queued`), `ConnWake` (`ready_ops`, `has_ready`,
\* the task waker, the `readable` read gate), and the socket's read and
\* write wake-ups. Written from the code, not from WsConnection.tla (which
\* abstracts all of this to "poll any active operation") or WsDriver.tla
\* (control queue, close handshake, timers: one operation, no wakers).
\*
\* The environment is hostile: a source becomes ready at any time and fires
\* whatever waker its stream last registered, from another thread, and the
\* two halves of `OpWaker::wake` (push under the lock; then `has_ready` and
\* the task wake) interleave with the task's `drain_ready`. A dropped
\* stream may leave its waker registered somewhere (a broadcast list, a
\* `select` arm) and that waker may fire later: a stale waker naming a slot
\* that was freed and reused (ABA). The client sends `subscribe` and
\* `complete` at any time and may stop reading (the sink blocks).
\*
\* Constants: SharedWaker models a socket that keeps one waker for both
\* directions (a write registration replaces the read one); axum's WebSocket
\* (tokio-tungstenite `compat.rs` `set_waker`) keeps them apart, which the
\* read gate relies on (WsOpTableSharedWaker.cfg shows what breaks otherwise).
\* `impl Drop for OpSlot` isolates panicking drops via `drop_isolated`, so a
\* source panicking in Drop never kills the connection task.
\*
\* Slot indices are 1-based here, 0-based in the code. Threshold stands for
\* ID_INDEX_THRESHOLD (8): crossing it needs Threshold + 1 operations at
\* once, so the model uses 2 (three operations) to cross it and shrink back.
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS MaxOps,        \* operations subscribed in a run (serials)
          Ids,           \* client ids
          MaxOperations, \* Config::max_operations
          Threshold,     \* ID_INDEX_THRESHOLD
          MaxMsgs,       \* client messages in a run
          MaxInbound,    \* client messages waiting in the socket at once
          MaxBlocks,     \* times the client stops reading
          PanickyDrop,   \* serials whose source panics in Drop
          SharedWaker

Serials == 1..MaxOps
MaxW == 2 * MaxOps
Wakers == 1..MaxW
NoReg == -1
ConnW == 0
Msgs == [k : {"sub", "complete"}, id : Ids]

VARIABLES
    opId, alive, subs,      \* serial -> id; in the table; serials used
    item,                   \* the source has an item (or its end) ready
    reg,                    \* serial -> waker its stream registered last
    mode, sole,             \* OpTable::Empty | One(sole) | Many
    slots, free, active,    \* MultiOps
    indexOn, index, local,  \* MultiOps.id_index, local_ready
    opWaker,                \* serial -> its OpWaker (0: polled with the task's cx)
    nW, wSlot, wQueued,     \* OpWaker objects created so far
    stale,                  \* wakers left registered by dropped streams
    shared, hasReady, firing, \* ConnWake.ready_ops, has_ready; mid-wake
    task, pc, woken, progress,
    inbound, msgs, readable, readReg,
    writable, writeReg, blocks,
    phase, dead, bad, hist

vars == <<opId, alive, subs, item, reg, mode, sole, slots, free, active, indexOn,
          index, local, opWaker, nW, wSlot, wQueued, stale, shared, hasReady,
          firing, task, pc, woken, progress, inbound, msgs, readable, readReg,
          writable, writeReg, blocks, phase, dead, bad, hist>>

\* Client ids are interchangeable (safety runs only: SYMMETRY is unsound
\* for temporal properties).
IdSymmetry == Permutations(Ids)

\* The state without the probes' history, for a VIEW when only the rules
\* and the temporal properties are checked (WsOpTableLiveness.cfg).
NoHist == <<opId, alive, subs, item, reg, mode, sole, slots, free, active, indexOn,
            index, local, opWaker, nW, wSlot, wQueued, stale, shared, hasReady,
            firing, task, pc, woken, progress, inbound, msgs, readable, readReg,
            writable, writeReg, blocks, phase, dead, bad>>

Init ==
    /\ opId =[s \in Serials |-> "none"] /\ alive = [s \in Serials |-> FALSE]
    /\ subs = 0 /\ item = [s \in Serials |-> FALSE] /\ reg = [s \in Serials |-> NoReg]
    /\ mode = "empty" /\ sole = 0 /\ slots = <<>> /\ free = <<>> /\ active = 0
    /\ indexOn = FALSE /\ index = [i \in Ids |-> 0] /\ local = <<>>
    /\ opWaker = [s \in Serials |-> 0] /\ nW = 0
    /\ wSlot = [w \in Wakers |-> 0] /\ wQueued = [w \in Wakers |-> FALSE]
    /\ stale = {} /\ shared = <<>> /\ hasReady = FALSE /\ firing = {}
    /\ task = "running" /\ pc = "read" /\ woken = FALSE /\ progress = FALSE
    /\ inbound = <<>> /\ msgs = 0 /\ readable = TRUE /\ readReg = "none"
    /\ writable = TRUE /\ writeReg = FALSE /\ blocks = 0
    /\ phase = "ready" /\ dead = FALSE /\ bad = FALSE
    /\ hist = [index |-> FALSE, shrunk |-> FALSE, reused |-> FALSE, regrown |-> FALSE,
               staleFired |-> FALSE, staleEntry |-> FALSE, dup |-> FALSE,
               parkedBlocked |-> FALSE, collapsed |-> FALSE, refused |-> FALSE]

Range(q) == {q[i] : i \in 1..Len(q)}
SlotOf(s) == CHOOSE k \in 1..Len(slots) : slots[k] = s
Occupied == {k \in 1..Len(slots) : slots[k] /= 0}
Live == {s \in Serials : alive[s]}
Running == task = "running" /\ ~dead /\ phase = "ready"

-----------------------------------------------------------------------------
\* Wakers (other threads).

\* OpWaker::wake_by_ref, first half: `queued.swap(true)`; if it was clear,
\* `push_ready` pushes the slot under the lock.
Fire1(w) ==
    IF wQueued[w] THEN UNCHANGED <<wQueued, shared, firing>>
    ELSE /\ wQueued' = [wQueued EXCEPT ![w] = TRUE]
         /\ shared' = Append(shared, wSlot[w])
         /\ firing' = firing \cup {w}

\* A source becomes ready and wakes what its stream registered.
Produce(s) ==
    /\ alive[s] /\ ~item[s] /\ phase = "ready" /\ ~dead
    /\ item' = [item EXCEPT ![s] = TRUE]
    /\ reg' = [reg EXCEPT ![s] = NoReg]
    /\ IF reg[s] > 0 THEN Fire1(reg[s]) /\ UNCHANGED woken
       ELSE IF reg[s] = ConnW THEN woken' = TRUE /\ UNCHANGED <<wQueued, shared, firing>>
       ELSE UNCHANGED <<woken, wQueued, shared, firing>>
    /\ UNCHANGED <<opId, alive, subs, mode, sole, slots, free, active, indexOn, index,
                   local, opWaker, nW, wSlot, stale, hasReady, task, pc, progress,
                   inbound, msgs, readable, readReg, writable, writeReg, blocks,
                   phase, dead, bad, hist>>

\* A waker a dropped stream left behind fires (once: it stays queued).
StaleFire(w) ==
    /\ w \in stale /\ ~dead
    /\ Fire1(w)
    /\ stale' = stale \ {w}
    /\ hist' = [hist EXCEPT !.staleFired = TRUE]
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                   indexOn, index, local, opWaker, nW, wSlot, hasReady, task, pc,
                   woken, progress, inbound, msgs, readable, readReg, writable,
                   writeReg, blocks, phase, dead, bad>>

\* Second half of push_ready: `has_ready.store(true)`, then wake_task.
Fire2(w) ==
    /\ w \in firing
    /\ hasReady' = TRUE /\ woken' = TRUE /\ firing' = firing \ {w}
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                   indexOn, index, local, opWaker, nW, wSlot, wQueued, stale, shared,
                   task, pc, progress, inbound, msgs, readable, readReg, writable,
                   writeReg, blocks, phase, dead, bad, hist>>

-----------------------------------------------------------------------------
\* The client and the socket.

Send(m) ==
    /\ msgs < MaxMsgs /\ phase = "ready" /\ Len(inbound) < MaxInbound
    /\ m.k = "sub" => subs + Cardinality({i \in 1..Len(inbound) : inbound[i].k = "sub"}) < MaxOps
    /\ inbound' = Append(inbound, m) /\ msgs' = msgs + 1
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                   indexOn, index, local, opWaker, nW, wSlot, wQueued, stale, shared,
                   hasReady, firing, task, pc, woken, progress, readable, readReg,
                   writable, writeReg, blocks, phase, dead, bad, hist>>

\* The socket wakes the waker registered for reads: ConnWake (sets
\* `readable`, wakes the task) or, with SharedWaker, the task's own waker.
DeliverRead ==
    /\ inbound /= <<>> /\ readReg /= "none"
    /\ readable' = (readable \/ readReg = "conn")
    /\ woken' = TRUE /\ readReg' = "none"
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                   indexOn, index, local, opWaker, nW, wSlot, wQueued, stale, shared,
                   hasReady, firing, task, pc, progress, inbound, msgs, writable,
                   writeReg, blocks, phase, dead, bad, hist>>

Block ==
    /\ writable /\ blocks < MaxBlocks
    /\ writable' = FALSE /\ blocks' = blocks + 1
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                   indexOn, index, local, opWaker, nW, wSlot, wQueued, stale, shared,
                   hasReady, firing, task, pc, woken, progress, inbound, msgs,
                   readable, readReg, writeReg, phase, dead, bad, hist>>

Unblock ==
    /\ ~writable
    /\ writable' = TRUE /\ writeReg' = FALSE
    /\ woken' = (woken \/ writeReg)
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                   indexOn, index, local, opWaker, nW, wSlot, wQueued, stale, shared,
                   hasReady, firing, task, pc, progress, inbound, msgs, readable,
                   readReg, blocks, phase, dead, bad, hist>>

-----------------------------------------------------------------------------
\* Dropping operations (OpSlot's Drop). A source panicking in Drop kills
\* the connection task unless the drop is isolated.

DeadIf(S) == dead' = (dead \/ (FALSE /\ (S \cap PanickyDrop) /= {}))
StaleAfter(S) == stale' = stale \cup {reg[s] : s \in {x \in S : reg[x] > 0}}
DropOps(S) ==
    /\ alive' = [s \in Serials |-> IF s \in S THEN FALSE ELSE alive[s]]
    /\ item' = [s \in Serials |-> IF s \in S THEN FALSE ELSE item[s]]
    /\ reg' = [s \in Serials |-> IF s \in S THEN NoReg ELSE reg[s]]
    /\ StaleAfter(S) /\ DeadIf(S)

\* MultiOps::remove_slot then OpTable::collapse_if_small.
RemoveSlot(k, localAfter) ==
    LET s == slots[k]
        slots1 == [slots EXCEPT ![k] = 0]
        left == active - 1
    IN /\ DropOps({s})
       /\ IF left = 0 THEN
             /\ mode' = "empty" /\ sole' = 0 /\ slots' = <<>> /\ free' = <<>> /\ active' = 0
             /\ indexOn' = FALSE /\ index' = [i \in Ids |-> 0] /\ local' = <<>>
             /\ shared' = <<>> /\ hasReady' = FALSE
             /\ UNCHANGED opWaker
          ELSE IF left = 1 THEN
             \* take_sole: the first occupied slot, its waker dropped.
             LET first == CHOOSE j \in 1..Len(slots1) :
                              slots1[j] /= 0 /\ \A i \in 1..(j - 1) : slots1[i] = 0 IN
             /\ mode' = "one" /\ sole' = slots1[first]
             /\ slots' = <<>> /\ free' = <<>> /\ active' = 0
             /\ indexOn' = FALSE /\ index' = [i \in Ids |-> 0] /\ local' = <<>>
             /\ shared' = <<>> /\ hasReady' = FALSE
             /\ opWaker' = [opWaker EXCEPT ![slots1[first]] = 0]
          ELSE
             /\ slots' = slots1 /\ free' = Append(free, k) /\ active' = left
             /\ index' = IF indexOn THEN [index EXCEPT ![opId[s]] = 0] ELSE index
             /\ local' = localAfter
             /\ UNCHANGED <<mode, sole, indexOn, shared, hasReady, opWaker>>

ContainsId(id) ==
    CASE mode = "empty" -> FALSE
      [] mode = "one" -> opId[sole] = id
      [] OTHER -> IF indexOn THEN index[id] /= 0
                  ELSE \E k \in Occupied : opId[slots[k]] = id

\* OpTable::insert (from_pair on One -> Many).
Insert(id) ==
    LET s == subs + 1 IN
    /\ subs' = s
    /\ opId' = [opId EXCEPT ![s] = id]
    /\ alive' = [alive EXCEPT ![s] = TRUE]
    /\ CASE mode = "empty" ->
              /\ mode' = "one" /\ sole' = s
              /\ UNCHANGED <<slots, free, active, indexOn, index, local, opWaker, nW,
                             wSlot, wQueued, hist>>
         [] mode = "one" ->
              \* from_pair: both get a fresh waker and are queued locally.
              /\ mode' = "many" /\ sole' = 0
              /\ slots' = <<sole, s>> /\ free' = <<>> /\ active' = 2
              /\ indexOn' = FALSE /\ index' = [i \in Ids |-> 0]
              /\ local' = <<1, 2>>
              /\ opWaker' = [opWaker EXCEPT ![sole] = nW + 1, ![s] = nW + 2]
              /\ nW' = nW + 2
              /\ wSlot' = [wSlot EXCEPT ![nW + 1] = 1, ![nW + 2] = 2]
              /\ wQueued' = [wQueued EXCEPT ![nW + 1] = TRUE, ![nW + 2] = TRUE]
              /\ hist' = [hist EXCEPT !.regrown = hist.collapsed]
         [] OTHER ->
              LET k == IF free /= <<>> THEN free[Len(free)] ELSE Len(slots) + 1
                  slots1 == IF free /= <<>> THEN [slots EXCEPT ![k] = s] ELSE Append(slots, s)
                  n == active + 1
              IN /\ slots' = slots1
                 /\ free' = IF free /= <<>> THEN SubSeq(free, 1, Len(free) - 1) ELSE free
                 /\ active' = n
                 /\ opWaker' = [opWaker EXCEPT ![s] = nW + 1]
                 /\ nW' = nW + 1
                 /\ wSlot' = [wSlot EXCEPT ![nW + 1] = k]
                 /\ wQueued' = [wQueued EXCEPT ![nW + 1] = TRUE]
                 /\ local' = Append(local, k)
                 /\ IF indexOn THEN /\ index' = [index EXCEPT ![id] = k] /\ UNCHANGED indexOn
                    ELSE IF n > Threshold THEN
                           /\ indexOn' = TRUE
                           /\ index' = [i \in Ids |-> IF \E j \in 1..Len(slots1) : slots1[j] /= 0 /\ opId'[slots1[j]] = i
                                                     THEN CHOOSE j \in 1..Len(slots1) : slots1[j] /= 0 /\ opId'[slots1[j]] = i
                                                     ELSE 0]
                    ELSE UNCHANGED <<indexOn, index>>
                 /\ hist' = [hist EXCEPT !.reused = hist.reused \/ free /= <<>>,
                                         !.index = hist.index \/ indexOn']
                 /\ UNCHANGED <<mode, sole>>

\* OpTable::remove_by_id (client complete).
RemoveById(id) ==
    CASE mode = "one" /\ opId[sole] = id ->
           /\ DropOps({sole})
           /\ mode' = "empty" /\ sole' = 0
           /\ UNCHANGED <<slots, free, active, indexOn, index, local, opWaker, shared, hasReady>>
      [] mode = "many" /\ ContainsId(id) ->
           LET k == IF indexOn THEN index[id]
                    ELSE CHOOSE j \in Occupied : opId[slots[j]] = id
           IN RemoveSlot(k, local)
      [] OTHER ->
           UNCHANGED <<alive, item, reg, stale, dead, mode, sole, slots, free, active,
                       indexOn, index, local, opWaker, shared, hasReady>>

\* cancel_all on a close (here: 4409 for a duplicate id).
CloseAll ==
    /\ phase' = "closed"
    /\ DropOps(Live)
    /\ mode' = "empty" /\ sole' = 0 /\ slots' = <<>> /\ free' = <<>> /\ active' = 0
    /\ indexOn' = FALSE /\ index' = [i \in Ids |-> 0] /\ local' = <<>>
    /\ shared' = <<>> /\ hasReady' = FALSE

-----------------------------------------------------------------------------
\* The connection task (Connection::poll_conn, one step per action).

TaskVars == <<task, pc, woken, progress>>

\* The read loop: `readable.swap(false)`, then `socket.poll_next` with the
\* ConnWake waker; a message sets `readable` again (connection.rs
\* poll_conn).
Read ==
    /\ Running /\ pc = "read"
    /\ IF readable /\ inbound /= <<>> THEN
          LET m == Head(inbound) IN
          /\ inbound' = Tail(inbound) /\ readable' = TRUE /\ progress' = TRUE
          /\ UNCHANGED <<readReg, pc>>
          /\ IF m.k = "complete" THEN
                /\ RemoveById(m.id)
                /\ hist' = [hist EXCEPT !.collapsed = hist.collapsed \/ (mode = "many" /\ mode' = "one"),
                                        !.shrunk = hist.shrunk \/ (indexOn /\ mode' = "many" /\ active' <= Threshold)]
                /\ UNCHANGED <<opId, subs, nW, wSlot, wQueued, phase>>
             ELSE IF ContainsId(m.id) THEN
                /\ CloseAll
                /\ UNCHANGED <<opId, subs, opWaker, nW, wSlot, wQueued, hist>>
             ELSE IF (CASE mode = "empty" -> 0 [] mode = "one" -> 1 [] OTHER -> active)
                     >= MaxOperations THEN
                \* Action::Refuse: an error reply, nothing registered.
                /\ hist' = [hist EXCEPT !.refused = TRUE]
                /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                               indexOn, index, local, opWaker, nW, wSlot, wQueued, stale,
                               shared, hasReady, phase, dead>>
             ELSE
                /\ Insert(m.id)
                /\ UNCHANGED <<item, reg, stale, shared, hasReady, phase, dead>>
       ELSE IF readable THEN
          \* poll_next is Pending: ConnWake is registered for reads.
          /\ readable' = FALSE /\ readReg' = "conn" /\ pc' = "write"
          /\ UNCHANGED <<inbound, progress, opId, alive, subs, item, reg, mode, sole,
                         slots, free, active, indexOn, index, local, opWaker, nW, wSlot,
                         wQueued, stale, shared, hasReady, phase, dead, hist>>
       ELSE
          /\ pc' = "write"
          /\ UNCHANGED <<inbound, readable, readReg, progress, opId, alive, subs, item,
                         reg, mode, sole, slots, free, active, indexOn, index, local,
                         opWaker, nW, wSlot, wQueued, stale, shared, hasReady, phase,
                         dead, hist>>
    /\ UNCHANGED <<firing, task, woken, msgs, writable, writeReg, blocks, bad>>

Goto(p) ==
    /\ pc' = p
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active, indexOn,
                   index, local, opWaker, nW, wSlot, wQueued, stale, shared, hasReady,
                   firing, task, woken, progress, inbound, msgs, readable, readReg,
                   writable, writeReg, blocks, phase, dead, bad, hist>>

\* poll_write, operations part.
Write ==
    /\ Running /\ pc = "write"
    /\ CASE mode = "empty" -> Goto("end")
         [] mode = "many" -> Goto("drainA")
         [] OTHER -> Goto("ready")

\* Where drain_ready leads: nothing queued ends the pass, else poll_ready
\* (poll_write) or the next pop (poll_next_op). Task-local, so folded
\* into the drain steps.
AfterDrain(after, l) ==
    IF l = <<>> THEN "end" ELSE IF after = "checkLocal" THEN "ready" ELSE "poll"

\* ConnWake::drain_ready: `has_ready.swap(false)`, then (separately) the
\* lock and append. `after` is where to go next.
DrainA(p, pB, after) ==
    /\ Running /\ pc = p
    /\ IF hasReady THEN /\ hasReady' = FALSE /\ pc' = pB
       ELSE /\ pc' = AfterDrain(after, local) /\ UNCHANGED hasReady
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active, indexOn,
                   index, local, opWaker, nW, wSlot, wQueued, stale, shared, firing,
                   task, woken, progress, inbound, msgs, readable, readReg, writable,
                   writeReg, blocks, phase, dead, bad, hist>>
DrainB(pB, after) ==
    /\ Running /\ pc = pB
    /\ local' = local \o shared /\ shared' = <<>> /\ pc' = AfterDrain(after, local \o shared)
    /\ hist' = [hist EXCEPT !.dup = hist.dup \/
                   \E i, j \in 1..Len(local \o shared) :
                       i < j /\ (local \o shared)[i] = (local \o shared)[j],
                            !.staleEntry = hist.staleEntry \/
                   \E i \in 1..Len(shared) : shared[i] \notin Occupied]
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active, indexOn,
                   index, opWaker, nW, wSlot, wQueued, stale, hasReady, firing, task,
                   woken, progress, inbound, msgs, readable, readReg, writable,
                   writeReg, blocks, phase, dead, bad>>

\* socket.poll_ready.
Ready ==
    /\ Running /\ pc = "ready"
    /\ IF writable THEN Goto("poll")
       ELSE /\ writeReg' = TRUE /\ pc' = "end"
            /\ readReg' = IF SharedWaker /\ readReg = "conn" THEN "task" ELSE readReg
            /\ hist' = [hist EXCEPT !.parkedBlocked = hist.parkedBlocked \/ mode /= "empty"]
            /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active,
                           indexOn, index, local, opWaker, nW, wSlot, wQueued, stale,
                           shared, hasReady, firing, task, woken, progress, inbound, msgs,
                           readable, writable, blocks, phase, dead, bad>>

\* A frame was produced by `s` (in slot k when Many): start_send, then the
\* operation either goes on (`next`, re-queued at the back) or ends
\* (`complete`, `error`, a panic: removed, its stream dropped first).
FrameNext(s, k, localAfter) ==
    /\ item' = [item EXCEPT ![s] = FALSE]
    /\ bad' = (bad \/ ~alive[s])
    /\ IF mode = "many"
       THEN LET w == opWaker[s] IN
            \* queued was cleared before the poll; enqueue_local sets it.
            /\ wQueued' = [wQueued EXCEPT ![w] = TRUE]
            /\ local' = Append(localAfter, k)
       ELSE UNCHANGED <<wQueued, local>>
    /\ progress' = TRUE /\ pc' = "read"
    /\ UNCHANGED <<opId, alive, subs, reg, mode, sole, slots, free, active, indexOn, index,
                   opWaker, nW, wSlot, stale, shared, hasReady, firing, task, woken,
                   inbound, msgs, readable, readReg, writable, writeReg, blocks, phase,
                   dead, hist>>

FrameLast(s, k, localAfter) ==
    /\ bad' = (bad \/ ~alive[s])
    /\ IF mode = "one"
       THEN /\ DropOps({s}) /\ mode' = "empty" /\ sole' = 0
            /\ UNCHANGED <<slots, free, active, indexOn, index, local, opWaker, shared,
                           hasReady, wQueued>>
       ELSE /\ RemoveSlot(k, localAfter)
            /\ wQueued' = [wQueued EXCEPT ![opWaker[s]] = FALSE]
    /\ progress' = TRUE /\ pc' = "read"
    /\ hist' = [hist EXCEPT !.collapsed = hist.collapsed \/ (mode = "many" /\ mode' = "one"),
                            !.shrunk = hist.shrunk \/ (indexOn /\ active' <= Threshold /\ mode' = "many")]
    /\ UNCHANGED <<opId, subs, nW, wSlot, firing, task, woken, inbound, msgs, readable,
                   readReg, writable, writeReg, blocks, phase>>

\* poll_next_op.
Poll ==
    /\ Running /\ pc = "poll"
    /\ IF mode = "one" THEN
          IF item[sole] THEN FrameNext(sole, 0, local) \/ FrameLast(sole, 0, local)
          ELSE /\ reg' = [reg EXCEPT ![sole] = ConnW] /\ pc' = "end"
               /\ UNCHANGED <<opId, alive, subs, item, mode, sole, slots, free, active,
                              indexOn, index, local, opWaker, nW, wSlot, wQueued, stale,
                              shared, hasReady, firing, task, woken, progress, inbound,
                              msgs, readable, readReg, writable, writeReg, blocks, phase,
                              dead, bad, hist>>
       ELSE IF mode = "empty" THEN Goto("end")
       ELSE IF local = <<>> THEN Goto("pdrainA")
       ELSE LET k == Head(local) IN
            IF k \notin Occupied THEN
               \* A stale entry for a vacant slot: skipped.
               /\ local' = Tail(local) /\ pc' = "poll"
               /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free,
                              active, indexOn, index, opWaker, nW, wSlot, wQueued, stale,
                              shared, hasReady, firing, task, woken, progress, inbound,
                              msgs, readable, readReg, writable, writeReg, blocks, phase,
                              dead, bad, hist>>
            ELSE LET s == slots[k]
                     w == opWaker[s]
                 IN IF item[s] THEN
                       \* `queued.store(false)`, poll, frame.
                       \/ FrameNext(s, k, Tail(local))
                       \/ FrameLast(s, k, Tail(local))
                    ELSE
                       /\ local' = Tail(local)
                       /\ wQueued' = [wQueued EXCEPT ![w] = FALSE]
                       /\ reg' = [reg EXCEPT ![s] = w] /\ pc' = "poll"
                       /\ UNCHANGED <<opId, alive, subs, item, mode, sole, slots, free,
                                      active, indexOn, index, opWaker, nW, wSlot, stale,
                                      shared, hasReady, firing, task, woken, progress,
                                      inbound, msgs, readable, readReg, writable, writeReg,
                                      blocks, phase, dead, bad, hist>>

\* End of one pass of the loop: another pass after progress, else Pending.
End ==
    /\ Running /\ pc = "end"
    /\ IF progress THEN /\ progress' = FALSE /\ pc' = "read" /\ UNCHANGED task
       ELSE /\ task' = "parked" /\ pc' = "read" /\ UNCHANGED progress
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active, indexOn,
                   index, local, opWaker, nW, wSlot, wQueued, stale, shared, hasReady,
                   firing, woken, inbound, msgs, readable, readReg, writable, writeReg,
                   blocks, phase, dead, bad, hist>>

\* The runtime polls a woken task.
Wake ==
    /\ task = "parked" /\ woken /\ ~dead /\ phase = "ready"
    /\ task' = "running" /\ woken' = FALSE
    /\ UNCHANGED <<opId, alive, subs, item, reg, mode, sole, slots, free, active, indexOn,
                   index, local, opWaker, nW, wSlot, wQueued, stale, shared, hasReady,
                   firing, pc, progress, inbound, msgs, readable, readReg, writable,
                   writeReg, blocks, phase, dead, bad, hist>>

TaskStep ==
    \/ Read \/ Write \/ Ready \/ Poll \/ End
    \/ DrainA("drainA", "drainB", "checkLocal") \/ DrainB("drainB", "checkLocal")
    \/ DrainA("pdrainA", "pdrainB", "pcheck") \/ DrainB("pdrainB", "pcheck")

Next ==
    \/ TaskStep \/ Wake
    \/ \E s \in Serials : Produce(s)
    \/ \E w \in Wakers : StaleFire(w) \/ Fire2(w)
    \/ \E m \in Msgs : Send(m)
    \/ DeliverRead \/ Block \/ Unblock
    \* Terminal or quiet (parked, nothing left for the environment to do).
    \/ ((phase = "closed" \/ dead \/ (task = "parked" /\ ~woken)) /\ UNCHANGED vars)

Fairness ==
    /\ WF_vars(TaskStep) /\ WF_vars(Wake) /\ WF_vars(DeliverRead) /\ WF_vars(Unblock)
    /\ \A w \in Wakers : WF_vars(Fire2(w))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Properties.

SlotOfLive(s) == IF mode = "many" THEN SlotOf(s) ELSE 0

\* `max_operations` accounting: the table's count is the live operations.
Accounting ==
    /\ Cardinality(Live) = (CASE mode = "empty" -> 0 [] mode = "one" -> 1 [] OTHER -> active)
    /\ Cardinality(Live) <= MaxOperations
    /\ mode = "many" => (active >= 2 /\ Occupied = {k \in Occupied : alive[slots[k]]}
                         /\ \A s \in Live : \E k \in Occupied : slots[k] = s)
    /\ mode = "one" => alive[sole]

\* The free list holds exactly the vacant slots, once each.
FreeListExact ==
    mode = "many" =>
        /\ Range(free) = (1..Len(slots)) \ Occupied
        /\ Len(free) = Cardinality(Range(free))

\* The lazy index, once built, agrees with the slots (no stale id after a
\* slot is freed and reused).
IndexConsistent ==
    (mode = "many" /\ indexOn) =>
        \A i \in Ids : index[i] = (IF \E k \in Occupied : opId[slots[k]] = i
                                   THEN CHOOSE k \in Occupied : opId[slots[k]] = i ELSE 0)

\* A queued waker's slot is in a queue (else its wakes are swallowed).
QueuedHasEntry ==
    mode = "many" =>
        \A s \in Live : wQueued[opWaker[s]] => SlotOf(s) \in Range(local) \cup Range(shared)

\* The model's own counters stay in their domains.
Bounded == nW <= MaxW /\ Len(local) <= 2 * MaxW /\ Len(shared) <= 2 * MaxW

\* No frame of an operation that left the table.
NoFrameFromDropped == ~bad

\* A panicking `Drop` does not take the connection down (P-1).
PanicIsolated == ~dead

\* The queues are bounded: one entry per waker at most.
QueueBounded == Len(local) + Len(shared) <= MaxW + Len(slots) + 2

\* No lost wake-up: an operation whose source is ready gets polled (and
\* its frame sent) once the client reads; fairness between operations is
\* part of this, since another always-ready operation could starve it.
Delivered ==
    \A s \in Serials :
        (alive[s] /\ item[s] /\ phase = "ready" /\ ~dead)
            ~> (~alive[s] \/ ~item[s] \/ phase /= "ready" \/ dead)

\* A client message (`complete`, `subscribe`) is read even while the
\* connection is parked: the read gate never swallows the socket's wake.
ReadNoticed ==
    (inbound /= <<>> /\ ~dead) ~> (inbound = <<>> \/ phase /= "ready" \/ dead)

\* Probes: each must be reported violated.
ProbeIndexBuilt == ~hist.index
ProbeShrunkWithIndex == ~hist.shrunk
ProbeSlotReused == ~hist.reused
ProbeCollapsedAndRegrown == ~hist.regrown
ProbeStaleFired == ~hist.staleFired
ProbeStaleEntry == ~hist.staleEntry
ProbeDuplicateEntry == ~hist.dup
ProbeParkedBlocked == ~hist.parkedBlocked
ProbeRefusedAtLimit == ~hist.refused
ProbeClosed == phase /= "closed"
=============================================================================
