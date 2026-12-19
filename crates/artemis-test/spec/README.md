# Model-checked state machines

TLA+ specifications for the lifecycles inside `artemis-test`'s helpers.
They are test helpers, so the failure that matters most is a helper that
passes when the server is wrong; then a helper that hangs; then a
misleading message. Each model is checked with
[`tla`](https://www.npmjs.com/package/tla) (`npx --yes tla@0.0.11`), with
the bounds stated. Historical pre-refactor models are preserved in git
history; every original violation is covered by regression tests in
`tests/implicit_states.rs` (or the unit tests named). `Probe*` invariants
are meant to be violated: each shows the model reaches a state the properties
talk about, so that a pass means something.

Where the helper is the client side of a protocol whose server side is
modelled in another crate, the model instantiates that server model
(through a symlink, `WsConnection.tla` and `SseResponse.tla` from
`crates/artemis-axum/spec/`), checks that the helper accepts everything
the server model can write, and plants deliberately wrong server
behaviour to check the helper rejects each one.

## The machines

### `BlockOn.tla`: `block_on` (src/runtime.rs)

One thread runs a future F to completion, parking while it is pending; F
may call `block_on` on an inner future G (nested). Each future's waker is
held by the environment, which fires it, drops it without firing (a
future that can never complete), or the thread is unparked spuriously.
The explicit machine is `runtime::BlockState` (`Polling`, `Parked`,
`Done`, `Stalled`) moved only by `runtime::transition` on
`BlockEvent::Ready` / `Checked { woken, held }`; every frame has its own
`woken` flag, and "held" is the waker's reference count above
`block_on`'s own two. A parked frame re-checks every 50 ms
(`park_timeout`), because a waker dropped while the thread is parked
never unparks it. Pinned by
`runtime::tests::transition_agrees_with_the_model_on_every_pair`.

The pool PR #47 added (`runtime::PooledSignal`, a per-thread stack of at
most 64 `(Arc<Signal>, Waker)` pairs) is modelled too: every frame takes
its pair from the pool (a fresh one when it is empty) and gives it back
when it returns or unwinds from the stall panic, after which the test may
catch the panic and call `block_on` again (`MaxRounds` top-level calls in
sequence). A future may keep a clone of its waker after it completed, and
the outer frame's registration is left behind when the inner frame's
panic unwinds through it; whoever holds such a clone wakes or drops it at
any time. `block_on` sees clones only through the reference count, so
"held" as the code sees it is the future's registration or any clone:
a pair is recycled only when `strong_count == 2` (no clone left) and the
pool has room. Pair ids are reused once a pair is gone (`MaxSignals` bounds
how many exist at once; TLC stops with an error if it is too small). Pinned by
`runtime::pool_tests::release_agrees_with_the_model_on_every_row`.

- Checked: `WakeNotLost`, `StallSound`, `DoneMeansFired`, `PoolClean` (a
  pooled pair has no clone, is not in use and is pooled once),
  `Exclusive` (nested frames never share a pair), `NoStrayClone` (a
  parked frame's pair has no clone but its future's) (invariants),
  `NoParkWithoutWaker` (action), `StallNoticed`, `Terminates`
  (temporal). Probes: `ProbeNestedDone`, `ProbeParkedThenDone`,
  `ProbeStalledF`, `ProbeStalledG`, `ProbeSpuriousPark`, and for the
  pool `ProbeReusedDone` (a later call completes on a recycled pair),
  `ProbeStaleFlag` (a recycled pair arrives with its `woken` flag set:
  cleared before the first poll), `ProbeCloneNotPooled`, `ProbePoolFull`
  (a pair dropped because the pool is full), `ProbeStrayCloneLater` (a
  clone from an earlier call is still out while a later call runs).
- Bounds: one spurious unpark (`MaxSpurious = 1`), one nesting level,
  two top-level calls (`MaxRounds = 2`), a pool of one (`MaxPool = 1`, so
  the full-pool path is taken; also run with `MaxPool = 2`,
  `MaxSignals = 7`: 83,898 states, the same result), `MaxSignals = 6`
  (7 and 8 give the same state count).
- Result: 79,904 distinct states (239,712 for the temporal check); every
  probe reached, nothing else violated.
- Not modelled: threads. The pool is a `thread_local!` and a pair is
  created with `thread::current()`, so a pooled pair only ever unparks
  the thread that created it (`pool_tests::pairs_stay_on_their_thread`);
  the count is read once, and a clone dropped on another thread
  concurrently with that read leaves the pair either recycled (the clone
  was already gone) or dropped (it was not): both are `Release` rows
  (`pool_tests::clones_woken_and_dropped_on_other_threads_never_reach_a_later_frame`).

### `TestStream.tla`: what `TestStream` reports (src/stream.rs)

The source makes responses ready, ends, stays pending, or stalls; the test
calls `drain_ready` / `assert_nothing_ready`, `take(1)` under `block_on`,
and `close`, in any order. The explicit machine is `stream::Observed`
(`Open`, `Ended`) moved only by `stream::observe` on `Polled::{Item, End,
Pending, Close}`; pinned by
`stream::tests::observe_agrees_with_the_model_on_every_pair`.

- Checked: `NothingReadyMeansOpen`, `TakeReportsEnd`, `NoHang`,
  `SeenCounts`. Probes: `ProbeTook`, `ProbeTakeEnded`,
  `ProbeNothingReadyPassed`, `ProbeNothingReadyFailedOnEnd`,
  `ProbeStalled`.
- Bounds: two responses (`MaxItems = 2`).
- Result: 163 distinct states, every probe reached.

### `IncrementalMerge.tla`: `merge_incremental` (src/incremental.rs)

A hostile server sends any sequence of payloads, one entry at a time
(`pending`, `incremental`, `completed`), and the collector may stop after
any payload. Two verdicts are kept side by side: the checker (`chk`) and
the protocol (`ref`), written independently from the rules
`artemis-core`'s `Publisher.tla` is checked against (`AnnouncedOnce`,
`AnnouncedBeforeUse`, `CompletedOnce`, `NoDataAfterCompleted`,
`EveryAnnouncedCompletes`, `DataOnce`, `ParentFirst`, `HasNextLastOnly`,
`EndedMeansLast`) and the payload format of `artemis-core`'s
`src/incremental/wire.rs`. The explicit machines are
`incremental::Phase` (`Initial`, `Open`, `Closed`, by `payload_transition`)
and one `IdState` per id (`Unknown`, `Pending`, `Completed`, by
`id_transition`); pinned by the two `*_agrees_with_the_model_on_every_pair`
unit tests.

- Checked: `CheckerSound` (the checker accepts only valid sequences),
  `CheckerComplete` (it accepts every valid one). Probes:
  `ProbeValidDeferAndStream`, `ProbeValidNested`, `ProbeRejected`.
- Bounds: two ids, three payloads, two entries per payload. An id's path
  is its parent (the root or another id) and its kind (fragment or
  stream); deferred data is one key, already present or new.
- Result: 633,624 distinct states, only the probes violated.
- Agreement with the real publisher: `tests/merge_agreement.rs` runs the
  server's payloads for `Publisher.tla`'s scenario shapes (nested,
  shared, stream in a fragment, best id, mixed, orphan), with and without
  failures, through the checker: all accepted, and without failures the
  merge equals `execute`'s data.

### `WsClient.tla`: the `graphql-transport-ws` checker (src/ws/check.rs)

The checker sits in `WsClient`'s in-memory socket and sees every client
message when the server reads it and every frame when the server writes
it, in the order the connection task did both. The server is
`WsConnection.tla` (`W`), plus what that model abstracts and the checker
sees: the control queue (`connection_ack`, refusals at the operation
limit, `pong`, the keep-alive `ping`, read-gated at `MaxCtrl` like
`CONTROL_LIMIT`), written in order before operation frames; each
operation's last frame; the close frame. The explicit machines are
`check::Conn` (by `conn_read` / `conn_write`) and, per id, `check::Op`
plus the count of refusals owed to cancelled subscribes (by `op_event`);
pinned by the three `*_agrees_with_the_model_on_every_pair` unit tests.
The checker does not know `max_operations`: a `subscribe` read while an
earlier one for the id is unanswered may be a refusal to come
(`Requested2`) or a duplicate (4409), and both are accepted.

- Checked: `NoViolation` with `Plant = "none"`: the checker flags nothing
  the server model can write (no false alarm). Probes: `ProbeRefused`,
  `ProbeOwed`, `ProbeExpect4409`, `ProbeExpect4401`, `ProbeExpect4429`,
  `ProbeClosedAsExpected`, `ProbeStreamed`, `ProbeAmbiguous`.
- Bounds: two ids, three operations in all (`MaxSerial = 3`), two events
  per operation, one operation at a time (`MaxOps = 1`, so refusals
  happen), a control queue of two.
- Result: 104,882 distinct states, `NoViolation` holds; every probe
  reached (`-continue` reports a state for its first violated invariant
  only, so `ProbeClosedAsExpected` shows when checked on its own).
- What the checker cannot see, so does not flag: a `next` for a
  subscribe the server refused at the operation limit (it does not know
  the limit, so a refused subscribe looks like a registered one until the
  refusal arrives); the close code after a subscribe read between
  `connection_init` and the ack (4401 if the hook still runs, registered
  if it has just accepted and the ack is queued).
- The first run found a false alarm in the checker (W-14): a subscribe
  refused at the limit, cancelled by the client, then subscribed again
  and accepted; the refusal (queued first) was taken as the answer to
  the new subscribe and the next `next` was flagged. Refusals are control
  frames written in order before any operation frame, so an owed refusal
  comes first and none is owed once a `next` or `complete` for the id is
  written; `op_event` now does both (unit tests `w14`, `w15`).
- Planted server bugs (`WsClientPlant*.cfg`, each checks `PlantCaught`:
  the wrong frame is flagged when written; `ProbePlanted` shows it is
  written), all caught:
  `nextAfterComplete`, `nextAfterCancel` (for an id whose unanswered
  subscribe the client cancelled), `nextBeforeAck`, `duplicateAck`,
  `frameAfterClose`, `wrongCloseCode` (4400 where the checker knows 4401 /
  4409 / 4429 is due), `unknownId`, `writeAfterPeerClose`, `keepServingDuplicate` (a
  `next` after a duplicate subscribe, instead of closing with 4409),
  `completeAfterError`, `errorForStreaming` (an `error` for a running
  operation after a message that closes the connection).

### `SseReader.tla`: the GraphQL-over-SSE reader (src/http.rs)

The server writes the body as `SseResponse.tla` does (opening comment,
`next` events, keep-alive comments, `complete`, or an abort); hyper ends
the body after the last frame, or the transport cuts it at any point,
possibly inside a frame. The reader is `SseDecoder` (frames split on a
blank line; a body that ends inside a frame is an error) and
`http::SseState` (`Open`, `Completed`, `Ended`) moved only by
`sse_transition`; pinned by
`http::tests::sse_transition_agrees_with_the_model_on_every_pair`.

- Checked: `AcceptedMeansValid` (an accepted body was written whole, ends
  with `complete`, and every `next` was returned) and `ValidIsAccepted`
  (no false alarm on anything `SseResponse` writes, keep-alives and
  shutdown included). Probes: `ProbeAccepted`, `ProbeShutdownAccepted`,
  `ProbeCutRefused`, `ProbePartialRefused`.
- Bounds: three responses (`MaxEvents = 3`).
- Result: 12,662 distinct states, only the probes violated.
- Planted (`SseReaderPlant*.cfg`), all refused (`AcceptedMeansValid`
  holds): `noComplete`, `eventAfterComplete`, `commentAfterComplete`,
  `otherEvent`.

### `SseStream.tla`: `SseStream` dual-API and early-return lifecycle (src/http.rs)

Models `SseStream`'s full caller-visible lifecycle across both `next_event()`
/ `collect()` and `next_response()` against any server body up to `MaxItems`
events (clean EOF or truncated partial frame). The explicit machine is
`http::SseStreamState` (`Open`, `Completed`, `ProtocolError`, `Ended`,
`EndedInvalid`, `FramingError`) moved only by `http::sse_stream_transition`
on `SseStreamEvent::{Input, FramingError}`; pinned by
`http::tests::sse_stream_transition_agrees_with_the_model_on_every_pair`.
`next_response()` drains through `Completed` to `Ended` on `complete` (catching
trailing events, trailing comments, and partial frames immediately) and is
fused once `Ended`; `next_event()` advances the same state without panicking on
non-GraphQL items.

- Checked: `TypeOK`, `AcceptedMeansValid` (returning `None` from
  `next_response()` guarantees the entire body was valid GraphQL-over-SSE),
  `FusedAfterEnd` (repeated polls after `Ended` never panic),
  `ValidBodyNoFalsePanic` (mixing `next_event()` and `next_response()` on a
  valid body never causes a false panic), `RawNeverProtocolPanics`.
- Probes: `ProbeFusedRepoll`, `ProbeValidMixed`, `ProbeEnded`,
  `ProbeCompleted`, `ProbeProtocolError`, `ProbeEndedInvalid`,
  `ProbeFramingError`.
- Bounds: `MaxItems = 3`.
- Result: 2,575 distinct states (depth 10), every probe reached, no property
  violated.

### `WsSocket.tla`: `WsClient` + `Shared` socket, violation, subscription, and stash lifecycle (src/ws/mod.rs)

Models the in-memory socket endpoints, deferred server protocol violation,
client-side active subscription tracking, close-frame preservation, and
stashing across `send_message`, `hang_up`, `ServerEnd`, `recv`, `next_for`,
and `close` / `Drop`. The explicit machines are `ws::SocketEndpoints` (`Open`,
`ClientGone`, `ServerGone`, `Closed`, moved only by `ws::endpoints_transition`)
and `ws::ViolationState` (`None`, `Pending`, `Reported`, pinned by
`ws::tests::violation_transition_agrees_with_the_model_on_every_pair`),
alongside `ws::WsStash` encapsulating the arrival-order buffer and per-id
index.

- Checked: `TypeOK`, `SentEqualsReceivedPlusQueued`, `NoNextForHang`
  (W-16/W-17: `next_for` never bypasses W-12 on an unsubscribed, hung-up,
  finished, or cancelled id), `ViolationReportedAtMostOnce` (W-18: consuming
  `Pending -> Reported` prevents double-panics across `poll_socket` and
  `close`/`Drop`), `ViolationNotLostOnClose`, `CloseNotLostToRecv` (W-19:
  `next_for` stashes `WsMessage::Close` so a subsequent `recv()` observes it).
- Probes: `ProbeViolationReportedAtClose`, `ProbeViolationReportedAtRecv`,
  `ProbeCloseSeenByBoth`, `ProbeOpCompleted`, `ProbeStashed`,
  `ProbeViolationPending`, `ProbeEndpointsClientGone`,
  `ProbeEndpointsServerGone`, `ProbeEndpointsClosed`.
- Bounds: `Ids = {"a", "b"}`, `MaxClientMsgs = 2`, `MaxServerMsgs = 2`.
- Result: 6,270 distinct states (depth 10), every probe reached, no property
  violated.

## Bugs found

| Id | Helper | Bug | Test |
| --- | --- | --- | --- |
| B-1 | `block_on` | a nested `block_on` consumed the outer frame's unpark token: hang | `b1_*` |
| B-2 | `block_on` | a future nobody can wake parked the thread for ever | `b2_*` |
| C-1 | `TestStream::assert_nothing_ready` | passed on a stream that had ended | `c1_*` |
| M-1..M-5 | `merge_incremental` | accepted a re-announced id, results in the initial payload, a field delivered twice (overwritten), top-level errors in a later payload, a pending path not in the data | `m1_*`..`m5_*` |
| W-1..W-11 | `WsClient` | checked nothing the server wrote | `ws::tests::w1`..`w11` |
| W-12 | `WsClient::next_for` | waited for ever on an id never subscribed | `w12_*` |
| W-13 | `WsClient` socket | never answered the client's close frame | `w13_*` |
| W-14 | the new WS checker | false alarm on a refusal owed to a cancelled subscribe | `ws::tests::w14`, `w15` |
| W-16 | `WsClient::send_message` | mutated `subscribed` before checking `client_gone`, bypassing W-12 after `hang_up` | `w16_*` |
| W-17 | `WsClient::next_for` | never removed completed or cancelled ids from `subscribed`, bypassing W-12 and hanging | `w17_*` |
| W-18 | `WsClient::poll_socket` / `close` | panicked on a cloned violation without consuming it, panicking a second time in `close()` | `ws::tests::w18_*` |
| W-19 | `WsClient::next_for` | consumed `WsMessage::Close` without stashing it, so a subsequent `recv()` missed it | `w19_*` |
| E-1..E-5 | SSE readers | dropped a truncated last event, accepted a body without `complete`, panicked on a UTF-8 character split across frames, `next_response` returned `None` at an end without `complete`, accepted events after `complete` | `e1_*`..`e5_*` |
| E-6 | `SseStream::next_response` | returned `None` immediately on `complete` without draining to EOF, silently accepting trailing events, comments, and partial frames | `e6_*` |
| E-7 | `SseStream::next_response` | not fused after `Ended`: extra poll panicked `"the body already ended"` | `e7_*` |
| E-8 | `SseStream::next_event` / `next_response` | `next_event` advanced body/decoder without updating `state`, causing false panics when mixing APIs | `e8_*` |
| P-1 | `HttpResponse::multipart` | ignored the status | `p1_*` |

## Not modelled

- The multipart reader (`parse_multipart`) reads a whole body in one pass
  (split on the delimiter) and keeps no state between calls;
  `http::tests::a_multipart_body_cut_anywhere_is_refused` cuts a real
  body at every byte, and the payloads it returns go through
  `merge_incremental` (above).
- The request builder and assertion wrappers (`tester.rs`, `response.rs`)
  hold no lifecycle: each call builds or reads one value.
- `WsClient`'s own sending side: the test decides what the client sends,
  including invalid messages on purpose; the checker classifies them as
  the server decodes them (`check::tests::client_messages_are_decoded_as_the_server_does`).

## Run them

From this directory:

```sh
npx --yes tla@0.0.11 -continue -deadlock BlockOn.tla | grep violated | sort | uniq -c
npx --yes tla@0.0.11 -continue -deadlock TestStream.tla | grep violated | sort | uniq -c
npx --yes tla@0.0.11 -continue -deadlock IncrementalMerge.tla | grep violated | sort | uniq -c
npx --yes tla@0.0.11 -continue -deadlock WsClient.tla | grep violated | sort | uniq -c
npx --yes tla@0.0.11 -continue -deadlock SseReader.tla | grep violated | sort | uniq -c
npx --yes tla@0.0.15 -continue -deadlock SseStream.tla | grep violated | sort | uniq -c
npx --yes tla@0.0.15 -continue -deadlock WsSocket.tla | grep violated | sort | uniq -c
# Each plant: the check passes, then its probe is reached.
for f in WsClientPlant*.cfg; do
  npx --yes tla@0.0.11 -deadlock -config $f WsClient.tla | grep -E "violated|No error"
  sed s/PlantCaught/ProbePlanted/ $f > /tmp/probe.cfg
  npx --yes tla@0.0.11 -deadlock -config /tmp/probe.cfg WsClient.tla | grep violated
done
for f in SseReaderPlant*.cfg; do
  npx --yes tla@0.0.11 -deadlock -config $f SseReader.tla | grep -E "violated|No error"
done
```

`-deadlock` turns off deadlock checking: every model has final states
(done, stalled, the body ended).

## Rerun when

- `runtime::transition`, `block_on`'s loop, `RECHECK` or `PooledSignal`
  changes (BlockOn).
- `stream::observe` or a `TestStream` method that polls changes
  (TestStream).
- `incremental::payload_transition`, `id_transition` or the checks in
  `merge_incremental` change, or the incremental delivery format does
  (IncrementalMerge; `artemis-core`'s `Publisher.tla` rules are its
  reference).
- `ws::check` changes, or the server's connection does
  (`crates/artemis-axum/spec/WsConnection.tla`, the control queue,
  `CONTROL_LIMIT`, refusals) (WsClient).
- `SseDecoder`, `sse_transition`, or the server's SSE body
  (`crates/artemis-axum/spec/SseResponse.tla`) changes (SseReader).
- `SseStreamState`, `sse_stream_transition`, `SseStream::next_event`, or
  `SseStream::next_response` changes (SseStream).
- `SocketEndpoints`, `ViolationState`, `WsStash`, `WsClient::send_message`,
  `poll_socket`, `next_for`, `recv`, `close`, or `Drop` changes (WsSocket).
