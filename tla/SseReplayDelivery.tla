---------------------------- MODULE SseReplayDelivery ----------------------------
(*
 * Formal model of ferry serve-mode SSE queuing, delivery, and Last-Event-ID replay
 * (`src/server.rs:821-927`).
 *
 * Maps each action to the exact Rust implementation at commit 3cd1d64:
 *   - PubAllocSeq:     queue_sse_message calling next_event_sequence.fetch_add(1) (server.rs:884)
 *   - PubPushHistory:  queue_sse_message locking replay_history and pushing event (server.rs:892-898)
 *   - PubDeliver:      queue_sse_message checking active_get_stream, sending to channel or
 *                      falling back to queued_messages (server.rs:900-926)
 *   - OpenInstall:     open_get_stream replacing active_get_stream (server.rs:829-837)
 *   - OpenSnapshot:    open_get_stream reading replay_history or draining queued_messages (server.rs:839-862)
 *   - OpenSendOne:     open_get_stream looping sender.send(msg).await BEFORE returning receiver (server.rs:864-869)
 *   - OpenFinish:      open_get_stream returning (receiver, replaced) to handler (server.rs:871)
 *   - ClientRead:      SseEventStream::poll_next delivering next event to HTTP client (server.rs:332-345)
 *   - ClientDisconnect: client closing GET SSE stream (sender becomes closed)
 *
 * Run commands:
 *   everystate tla/SseReplayDelivery.tla
 *   everystate -config tla/SseReplayDeliveryCurrentDeadlock.cfg tla/SseReplayDelivery.tla
 *   everystate -config tla/SseReplayDeliveryCurrentOrderDup.cfg tla/SseReplayDelivery.tla
 *)

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    MaxEvents,          \* Number of backend events generated (e.g. 3)
    ChannelCap,         \* Bounded mpsc channel capacity (models GET_STREAM_CAPACITY = 256)
    QueueLimit,         \* Queued message limit > ChannelCap (models QUEUED_MESSAGE_LIMIT = 1024)
    HistoryLimit,       \* Replay history limit (models SSE_REPLAY_HISTORY_LIMIT = 256)
    MaxOpens,           \* Max number of GET stream opens/reconnects (e.g. 2)
    FixAtomicOpenAndSeq,\* TRUE = unify seq + history + queued + active_get_stream under one lock
    FixPrefixStream     \* TRUE = deliver replay/queued from per-stream prefixBuf before polling chan

VARIABLES
    nextSeq,         \* 1..(MaxEvents + 1): next_event_sequence
    history,         \* Seq(1..MaxEvents): replay_history
    queued,          \* Seq(1..MaxEvents): queued_messages
    streamOpen,      \* BOOLEAN: active_get_stream.is_some()
    streamReturned,  \* BOOLEAN: open_get_stream returned receiver so client can poll
    chan,            \* Seq(1..MaxEvents): live bounded mpsc channel (Len <= ChannelCap)
    prefixBuf,       \* Seq(1..MaxEvents): per-stream prefix drained before chan (fixed design)
    openCount,       \* 0..MaxOpens: number of times open_get_stream started
    openPc,          \* "idle" | "installed" | "sending": open_get_stream multi-step PC
    openUseReplay,   \* BOOLEAN: whether current open has Last-Event-ID
    openAfterSeq,    \* 0..MaxEvents: parsed Last-Event-ID sequence
    openToSend,      \* Seq(1..MaxEvents): local queued_messages Vec inside open_get_stream
    pubPc,           \* [1..MaxEvents -> {"unused", "got_seq", "in_history", "done"}]
    delivered,       \* Seq(1..MaxEvents): events delivered to client on current stream
    clientLastId,    \* 0..MaxEvents: last event sequence seen by client across reconnects
    openBlocked      \* BOOLEAN: latch set if open_get_stream blocks on full chan before returning receiver

vars == <<
    nextSeq, history, queued, streamOpen, streamReturned, chan, prefixBuf,
    openCount, openPc, openUseReplay, openAfterSeq, openToSend, pubPc,
    delivered, clientLastId, openBlocked
>>

Events == 1..MaxEvents

Range(seq) == {seq[i] : i \in 1..Len(seq)}

FilterAfter(seq, after) ==
    SelectSeq(seq, LAMBDA x : x > after)

FilterNotIn(seq, excluded) ==
    SelectSeq(seq, LAMBDA x : ~(x \in excluded))

AppendBounded(seq, item, limit) ==
    IF Len(seq) >= limit
    THEN Append(Tail(seq), item)
    ELSE Append(seq, item)

TypeOK ==
    /\ nextSeq \in 1..(MaxEvents + 1)
    /\ history \in Seq(Events)
    /\ queued \in Seq(Events)
    /\ streamOpen \in BOOLEAN
    /\ streamReturned \in BOOLEAN
    /\ chan \in Seq(Events)
    /\ Len(chan) <= ChannelCap
    /\ prefixBuf \in Seq(Events)
    /\ openCount \in 0..MaxOpens
    /\ openPc \in {"idle", "installed", "sending"}
    /\ openUseReplay \in BOOLEAN
    /\ openAfterSeq \in 0..MaxEvents
    /\ openToSend \in Seq(Events)
    /\ pubPc \in [Events -> {"unused", "got_seq", "in_history", "done"}]
    /\ delivered \in Seq(Events)
    /\ clientLastId \in 0..MaxEvents
    /\ openBlocked \in BOOLEAN

Init ==
    /\ nextSeq = 1
    /\ history = <<>>
    /\ queued = <<>>
    /\ streamOpen = FALSE
    /\ streamReturned = FALSE
    /\ chan = <<>>
    /\ prefixBuf = <<>>
    /\ openCount = 0
    /\ openPc = "idle"
    /\ openUseReplay = FALSE
    /\ openAfterSeq = 0
    /\ openToSend = <<>>
    /\ pubPc = [e \in Events |-> "unused"]
    /\ delivered = <<>>
    /\ clientLastId = 0
    /\ openBlocked = FALSE

(*
 * Fixed atomic queue_sse_message (when FixAtomicOpenAndSeq = TRUE):
 * Assigns sequence, pushes to history, and delivers to live channel (if open and has room)
 * or queued_messages under one lock.
 *)
PubAtomic ==
    /\ FixAtomicOpenAndSeq
    /\ nextSeq <= MaxEvents
    /\ LET e == nextSeq IN
       /\ pubPc[e] = "unused"
       /\ nextSeq' = nextSeq + 1
       /\ pubPc' = [pubPc EXCEPT ![e] = "done"]
       /\ history' = AppendBounded(history, e, HistoryLimit)
       /\ IF streamOpen /\ Len(chan) < ChannelCap THEN
              /\ chan' = Append(chan, e)
              /\ UNCHANGED queued
          ELSE IF ~streamOpen THEN
              /\ queued' = AppendBounded(queued, e, QueueLimit)
              /\ UNCHANGED chan
          ELSE
              \* Channel full while stream open: backpressure (cannot enqueue until client reads)
              FALSE
    /\ UNCHANGED <<streamOpen, streamReturned, prefixBuf, openCount, openPc,
                   openUseReplay, openAfterSeq, openToSend, delivered, clientLastId, openBlocked>>

(*
 * Current code queue_sse_message step 1: fetch_add(1) outside any lock (server.rs:884).
 *)
PubAllocSeq ==
    /\ ~FixAtomicOpenAndSeq
    /\ nextSeq <= MaxEvents
    /\ LET e == nextSeq IN
       /\ pubPc[e] = "unused"
       /\ nextSeq' = nextSeq + 1
       /\ pubPc' = [pubPc EXCEPT ![e] = "got_seq"]
    /\ UNCHANGED <<history, queued, streamOpen, streamReturned, chan, prefixBuf,
                   openCount, openPc, openUseReplay, openAfterSeq, openToSend,
                   delivered, clientLastId, openBlocked>>

(*
 * Current code queue_sse_message step 2: push into replay_history (server.rs:892-898).
 *)
PubPushHistory(e) ==
    /\ ~FixAtomicOpenAndSeq
    /\ pubPc[e] = "got_seq"
    /\ history' = AppendBounded(history, e, HistoryLimit)
    /\ pubPc' = [pubPc EXCEPT ![e] = "in_history"]
    /\ UNCHANGED <<nextSeq, queued, streamOpen, streamReturned, chan, prefixBuf,
                   openCount, openPc, openUseReplay, openAfterSeq, openToSend,
                   delivered, clientLastId, openBlocked>>

(*
 * Current code queue_sse_message step 3: read active_get_stream; if open send to chan,
 * else append to queued_messages (server.rs:900-926).
 *)
PubDeliver(e) ==
    /\ ~FixAtomicOpenAndSeq
    /\ pubPc[e] = "in_history"
    /\ IF streamOpen THEN
           /\ Len(chan) < ChannelCap
           /\ chan' = Append(chan, e)
           /\ UNCHANGED queued
       ELSE
           /\ queued' = AppendBounded(queued, e, QueueLimit)
           /\ UNCHANGED chan
    /\ pubPc' = [pubPc EXCEPT ![e] = "done"]
    /\ UNCHANGED <<nextSeq, history, streamOpen, streamReturned, prefixBuf,
                   openCount, openPc, openUseReplay, openAfterSeq, openToSend,
                   delivered, clientLastId, openBlocked>>

(*
 * Fixed atomic open_get_stream (when FixAtomicOpenAndSeq = TRUE /\ FixPrefixStream = TRUE):
 * Under one lock: snapshots replay_history (if Last-Event-ID) or drains queued_messages into
 * prefixBuf, installs fresh empty chan as active_get_stream, and immediately returns receiver.
 *)
OpenAtomic(useReplay) ==
    /\ FixAtomicOpenAndSeq
    /\ FixPrefixStream
    /\ openPc = "idle"
    /\ openCount < MaxOpens
    /\ (useReplay => clientLastId > 0)
    /\ (~useReplay => clientLastId = 0)
    /\ LET snap == IF useReplay THEN FilterAfter(history, clientLastId) ELSE queued
           replayed == Range(snap)
       IN
       /\ prefixBuf' = snap
       /\ queued' = IF useReplay THEN FilterNotIn(queued, replayed) ELSE <<>>
       /\ chan' = <<>>
       /\ streamOpen' = TRUE
       /\ streamReturned' = TRUE
       /\ delivered' = <<>>
       /\ openCount' = openCount + 1
    /\ UNCHANGED <<nextSeq, history, openPc, openUseReplay, openAfterSeq, openToSend,
                   pubPc, clientLastId, openBlocked>>

(*
 * Partially fixed open_get_stream (FixAtomicOpenAndSeq = TRUE, FixPrefixStream = FALSE):
 * Snapshots atomically with installing active_get_stream, then still sends synchronously
 * into chan before returning receiver (reproduces the > ChannelCap deadlock alone!).
 *)
OpenAtomicSyncSend(useReplay) ==
    /\ FixAtomicOpenAndSeq
    /\ ~FixPrefixStream
    /\ openPc = "idle"
    /\ openCount < MaxOpens
    /\ (useReplay => clientLastId > 0)
    /\ (~useReplay => clientLastId = 0)
    /\ LET snap == IF useReplay THEN FilterAfter(history, clientLastId) ELSE queued
           replayed == Range(snap)
       IN
       /\ openToSend' = snap
       /\ queued' = IF useReplay THEN FilterNotIn(queued, replayed) ELSE <<>>
       /\ chan' = <<>>
       /\ streamOpen' = TRUE
       /\ streamReturned' = FALSE
       /\ delivered' = <<>>
       /\ openCount' = openCount + 1
       /\ openPc' = "sending"
       /\ openUseReplay' = useReplay
       /\ openAfterSeq' = IF useReplay THEN clientLastId ELSE 0
    /\ UNCHANGED <<nextSeq, history, prefixBuf, pubPc, clientLastId, openBlocked>>

(*
 * Current code open_get_stream step 1: install new active_get_stream FIRST (server.rs:829-837).
 * Note: receiver has NOT been returned to HTTP handler yet (streamReturned = FALSE).
 *)
OpenInstall(useReplay) ==
    /\ ~FixAtomicOpenAndSeq
    /\ openPc = "idle"
    /\ openCount < MaxOpens
    /\ (useReplay => clientLastId > 0)
    /\ (~useReplay => clientLastId = 0)
    /\ streamOpen' = TRUE
    /\ streamReturned' = FALSE
    /\ chan' = <<>>
    /\ prefixBuf' = <<>>
    /\ delivered' = <<>>
    /\ openCount' = openCount + 1
    /\ openPc' = "installed"
    /\ openUseReplay' = useReplay
    /\ openAfterSeq' = IF useReplay THEN clientLastId ELSE 0
    /\ UNCHANGED <<nextSeq, history, queued, openToSend, pubPc, clientLastId, openBlocked>>

(*
 * Current code open_get_stream step 2: snapshot replay_history or drain queued_messages
 * AFTER active_get_stream was already installed (server.rs:839-862).
 *)
OpenSnapshot ==
    /\ ~FixAtomicOpenAndSeq
    /\ openPc = "installed"
    /\ LET snap == IF openUseReplay THEN FilterAfter(history, openAfterSeq) ELSE queued
           replayed == Range(snap)
       IN
       /\ queued' = IF openUseReplay THEN FilterNotIn(queued, replayed) ELSE <<>>
       /\ IF FixPrefixStream THEN
              /\ prefixBuf' = snap
              /\ streamReturned' = TRUE
              /\ openPc' = "idle"
              /\ openToSend' = <<>>
          ELSE
              /\ openToSend' = snap
              /\ openPc' = "sending"
              /\ UNCHANGED <<prefixBuf, streamReturned>>
    /\ UNCHANGED <<nextSeq, history, streamOpen, chan, openCount, openUseReplay,
                   openAfterSeq, pubPc, delivered, clientLastId, openBlocked>>

(*
 * Current code open_get_stream step 3: loop `sender.send(message).await` (server.rs:864-869).
 * If chan is already at ChannelCap while streamReturned = FALSE, nobody can drain chan:
 * sender.send().await deadlocks forever!
 *)
OpenSendOne ==
    /\ openPc = "sending"
    /\ Len(openToSend) > 0
    /\ IF Len(chan) < ChannelCap THEN
           /\ chan' = Append(chan, Head(openToSend))
           /\ openToSend' = Tail(openToSend)
           /\ UNCHANGED openBlocked
       ELSE
           /\ openBlocked' = TRUE
           /\ UNCHANGED <<chan, openToSend>>
    /\ UNCHANGED <<nextSeq, history, queued, streamOpen, streamReturned, prefixBuf,
                   openCount, openPc, openUseReplay, openAfterSeq, pubPc,
                   delivered, clientLastId>>

(*
 * Current code open_get_stream step 4: return (receiver, replaced) to handler (server.rs:871).
 *)
OpenFinish ==
    /\ openPc = "sending"
    /\ Len(openToSend) = 0
    /\ openPc' = "idle"
    /\ streamReturned' = TRUE
    /\ UNCHANGED <<nextSeq, history, queued, streamOpen, chan, prefixBuf,
                   openCount, openUseReplay, openAfterSeq, openToSend, pubPc,
                   delivered, clientLastId, openBlocked>>

(*
 * HTTP client polls SseEventStream and receives the next event (server.rs:332-345).
 * Only possible once open_get_stream has returned receiver (streamReturned = TRUE).
 *)
ClientRead ==
    /\ streamOpen
    /\ streamReturned
    /\ IF Len(prefixBuf) > 0 THEN
           LET e == Head(prefixBuf) IN
           /\ prefixBuf' = Tail(prefixBuf)
           /\ delivered' = Append(delivered, e)
           /\ clientLastId' = e
           /\ UNCHANGED chan
       ELSE IF Len(chan) > 0 THEN
           LET e == Head(chan) IN
           /\ chan' = Tail(chan)
           /\ delivered' = Append(delivered, e)
           /\ clientLastId' = e
           /\ UNCHANGED prefixBuf
       ELSE
           FALSE
    /\ UNCHANGED <<nextSeq, history, queued, streamOpen, streamReturned,
                   openCount, openPc, openUseReplay, openAfterSeq, openToSend,
                   pubPc, openBlocked>>

(*
 * Client disconnects from an active returned SSE stream.
 *)
ClientDisconnect ==
    /\ streamOpen
    /\ streamReturned
    /\ streamOpen' = FALSE
    /\ streamReturned' = FALSE
    /\ chan' = <<>>
    /\ prefixBuf' = <<>>
    /\ UNCHANGED <<nextSeq, history, queued, openCount, openPc, openUseReplay,
                   openAfterSeq, openToSend, pubPc, delivered, clientLastId, openBlocked>>

Next ==
    \/ PubAtomic
    \/ PubAllocSeq
    \/ \E e \in Events : PubPushHistory(e)
    \/ \E e \in Events : PubDeliver(e)
    \/ \E r \in BOOLEAN : OpenAtomic(r)
    \/ \E r \in BOOLEAN : OpenAtomicSyncSend(r)
    \/ \E r \in BOOLEAN : OpenInstall(r)
    \/ OpenSnapshot
    \/ OpenSendOne
    \/ OpenFinish
    \/ ClientRead
    \/ ClientDisconnect

Spec == Init /\ [][Next]_vars

(* Safety invariants *)

\* open_get_stream must never deadlock trying to push into a full channel before returning receiver.
NoOpenDeadlock == ~openBlocked

\* A client stream must never receive the same event sequence number twice.
NoDuplicateOnStream ==
    \A i, j \in 1..Len(delivered) : (i # j) => (delivered[i] # delivered[j])

\* Events delivered on a stream must arrive in strictly increasing sequence order.
StrictlyIncreasingDelivery ==
    \A i \in 1..Len(delivered) :
        (i < Len(delivered)) => (delivered[i] < delivered[i + 1])

=============================================================================
