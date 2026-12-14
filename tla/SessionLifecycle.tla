---------------------------- MODULE SessionLifecycle ----------------------------
(*
 * Formal model of ferry serve-mode SessionState lifecycle (`src/server.rs`).
 *
 * Maps each action to the exact Rust implementation at commit 3cd1d64:
 *   - OpenGetStream:           get_legacy_sse_handler + SessionState::open_get_stream (server.rs:821-837, 1329-1387)
 *   - ClientDisconnectStream:  SseEventStream::drop triggered by client disconnect (server.rs:348-364)
 *   - RunDropCleanupTask:      spawned task calling SessionState::schedule_legacy_cleanup (server.rs:358-362, 963-983)
 *   - LegacyCleanupFire:       LEGACY_SESSION_RECONNECT_GRACE timer expiring -> remove + shutdown (server.rs:976-981)
 *   - TickIdle:                last_activity.elapsed() >= idle_timeout
 *   - ReaperCheckIdle:         spawn_idle_reaper checking session.is_idle() (server.rs:536, 784-800)
 *   - ReaperRemoveAndShutdown: spawn_idle_reaper calling registry.remove() + shutdown() (server.rs:539-543)
 *   - HttpLookupSession:       post_*_handler calling sessions.get() + session.touch() (server.rs:1192-1198, 1400-1405)
 *   - HttpInsertPending:       SessionState::send_request calling insert_pending_request() (server.rs:723, 802-811)
 *   - HttpComplete:            handle_backend_message delivering response to pending request (server.rs:932-946)
 *   - BackendFail:             SessionState::fail removing session and draining pending requests (server.rs:985-1009)
 *
 * Run commands:
 *   everystate tla/SessionLifecycle.tla
 *   everystate -config tla/SessionLifecycleCurrentDropBug.cfg tla/SessionLifecycle.tla
 *   everystate -config tla/SessionLifecycleCurrentReaperBug.cfg tla/SessionLifecycle.tla
 *   everystate -config tla/SessionLifecycleCurrentCloseBug.cfg tla/SessionLifecycle.tla
 *)

EXTENDS Naturals, FiniteSets

CONSTANTS
    MaxStreams,
    FixDropStreamId,
    FixReaperAtomic,
    FixCloseGuard

VARIABLES
    inRegistry,      \* BOOLEAN: session present in SessionRegistryInner.sessions
    closed,          \* BOOLEAN: SessionState.closed AtomicBool
    activeStream,    \* 0..MaxStreams: 0 = None, k = ActiveGetStream.stream_id
    nextStreamId,    \* 1..(MaxStreams + 1): SessionState.next_get_stream_id
    droppedStreams,  \* SUBSET (1..MaxStreams): pending SseEventStream::drop tasks not yet executed
    cleanupTimer,    \* "none" | "armed" | "fired": SessionState.legacy_cleanup_task
    reaperPc,        \* "idle" | "checked_idle": spawn_idle_reaper check-then-remove PC
    reqPc,           \* "none" | "got_session" | "pending" | "done": HTTP POST handler PC
    idleElapsed,     \* BOOLEAN: whether last_activity.elapsed() >= idle_timeout
    killedWhileLive  \* BOOLEAN: latch set if cleanup or reaper destroys a live/active session

vars == <<
    inRegistry, closed, activeStream, nextStreamId, droppedStreams,
    cleanupTimer, reaperPc, reqPc, idleElapsed, killedWhileLive
>>

TypeOK ==
    /\ inRegistry \in BOOLEAN
    /\ closed \in BOOLEAN
    /\ activeStream \in 0..MaxStreams
    /\ nextStreamId \in 1..(MaxStreams + 1)
    /\ droppedStreams \subseteq (1..MaxStreams)
    /\ cleanupTimer \in {"none", "armed", "fired"}
    /\ reaperPc \in {"idle", "checked_idle"}
    /\ reqPc \in {"none", "got_session", "pending", "done"}
    /\ idleElapsed \in BOOLEAN
    /\ killedWhileLive \in BOOLEAN

Init ==
    /\ inRegistry = TRUE
    /\ closed = FALSE
    /\ activeStream = 1
    /\ nextStreamId = 2
    /\ droppedStreams = {}
    /\ cleanupTimer = "none"
    /\ reaperPc = "idle"
    /\ reqPc = "none"
    /\ idleElapsed = FALSE
    /\ killedWhileLive = FALSE

(*
 * get_legacy_sse_handler + SessionState::open_get_stream (server.rs:821-837, 1360-1386):
 * Cancels any armed cleanup task, touches last_activity, and replaces active_get_stream.
 * Replacing an existing ActiveGetStream drops its mpsc::Sender, causing axum to finish
 * and drop the old SseEventStream (enqueuing its Drop task in droppedStreams).
 *)
OpenGetStream ==
    /\ inRegistry
    /\ ~closed
    /\ nextStreamId <= MaxStreams
    /\ activeStream' = nextStreamId
    /\ nextStreamId' = nextStreamId + 1
    /\ droppedStreams' = IF activeStream # 0
                         THEN droppedStreams \cup {activeStream}
                         ELSE droppedStreams
    /\ cleanupTimer' = IF cleanupTimer = "armed" THEN "none" ELSE cleanupTimer
    /\ idleElapsed' = FALSE
    /\ UNCHANGED <<inRegistry, closed, reaperPc, reqPc, killedWhileLive>>

(*
 * Client drops the TCP connection on the current active SSE stream.
 * Axum drops SseEventStream, which spawns the Drop cleanup task.
 *)
ClientDisconnectStream ==
    /\ activeStream # 0
    /\ droppedStreams' = droppedStreams \cup {activeStream}
    /\ activeStream' = 0
    /\ UNCHANGED <<inRegistry, closed, nextStreamId, cleanupTimer, reaperPc, reqPc, idleElapsed, killedWhileLive>>

(*
 * SseEventStream::drop spawned task runs session.schedule_legacy_cleanup()
 * (server.rs:358-362, 963-983).
 *
 * Current code (FixDropStreamId = FALSE): ignores which stream_id dropped and does not
 * check active_get_stream; unconditionally arms cleanupTimer if none is armed.
 * Fixed code   (FixDropStreamId = TRUE):  only arms cleanup if no newer stream is active.
 *)
RunDropCleanupTask(s) ==
    /\ s \in droppedStreams
    /\ droppedStreams' = droppedStreams \ {s}
    /\ cleanupTimer' =
        IF ~inRegistry \/ closed \/ cleanupTimer # "none" THEN
            cleanupTimer
        ELSE IF FixDropStreamId /\ activeStream # 0 THEN
            cleanupTimer
        ELSE
            "armed"
    /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, reaperPc, reqPc, idleElapsed, killedWhileLive>>

(*
 * LEGACY_SESSION_RECONNECT_GRACE timer fires (server.rs:976-981):
 * Removes the session from registry and calls shutdown_for_cleanup().
 * Fixed code re-checks that no active stream exists under lock before removing.
 *)
LegacyCleanupFire ==
    /\ cleanupTimer = "armed"
    /\ IF FixDropStreamId /\ activeStream # 0 THEN
           /\ cleanupTimer' = "none"
           /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, reaperPc, reqPc, idleElapsed, killedWhileLive>>
       ELSE IF inRegistry THEN
           /\ killedWhileLive' = (killedWhileLive \/ activeStream # 0)
           /\ inRegistry' = FALSE
           /\ closed' = TRUE
           /\ activeStream' = 0
           /\ cleanupTimer' = "fired"
           /\ reqPc' = IF reqPc = "pending" THEN "done" ELSE reqPc
           /\ UNCHANGED <<nextStreamId, droppedStreams, reaperPc, idleElapsed>>
       ELSE
           /\ cleanupTimer' = "fired"
           /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, reaperPc, reqPc, idleElapsed, killedWhileLive>>

(*
 * Abstract clock advance: last_activity.elapsed() reaches idle_timeout.
 *)
TickIdle ==
    /\ inRegistry
    /\ ~closed
    /\ ~idleElapsed
    /\ reqPc # "pending"
    /\ idleElapsed' = TRUE
    /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, cleanupTimer, reaperPc, reqPc, killedWhileLive>>

(*
 * spawn_idle_reaper checks session.is_idle(idle_timeout) (server.rs:536, 784-800).
 *
 * Current code (FixReaperAtomic = FALSE): check and registry.remove() are two separate steps.
 * Fixed code   (FixReaperAtomic = TRUE):  check and remove/close execute atomically under lock
 *                                         (and only when no HTTP handler holds an un-inserted lookup,
 *                                          or lookup checks closed atomically with insert).
 *)
ReaperCheckIdle ==
    /\ inRegistry
    /\ ~closed
    /\ reaperPc = "idle"
    /\ idleElapsed
    /\ reqPc # "pending"
    /\ activeStream = 0
    /\ IF FixReaperAtomic THEN
           /\ inRegistry' = FALSE
           /\ closed' = TRUE
           /\ cleanupTimer' = IF cleanupTimer = "armed" THEN "none" ELSE cleanupTimer
           /\ UNCHANGED <<activeStream, nextStreamId, droppedStreams, reaperPc, reqPc, idleElapsed, killedWhileLive>>
       ELSE
           /\ reaperPc' = "checked_idle"
           /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, cleanupTimer, reqPc, idleElapsed, killedWhileLive>>

(*
 * Second half of non-atomic idle reaper: registry.remove(&session.id) + session.shutdown()
 * (server.rs:539-543).
 *)
ReaperRemoveAndShutdown ==
    /\ reaperPc = "checked_idle"
    /\ reaperPc' = "idle"
    /\ IF inRegistry THEN
           /\ killedWhileLive' = (killedWhileLive \/ activeStream # 0 \/ reqPc = "pending" \/ ~idleElapsed)
           /\ inRegistry' = FALSE
           /\ closed' = TRUE
           /\ activeStream' = 0
           /\ cleanupTimer' = IF cleanupTimer = "armed" THEN "none" ELSE cleanupTimer
           /\ reqPc' = IF reqPc = "pending" THEN "done" ELSE reqPc
           /\ UNCHANGED <<nextStreamId, droppedStreams, idleElapsed>>
       ELSE
           /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, cleanupTimer, reqPc, idleElapsed, killedWhileLive>>

(*
 * post_mcp_handler / post_legacy_messages_handler looks up Arc<SessionState> in registry
 * and calls session.touch() (server.rs:1192-1198, 1400-1405).
 *)
HttpLookupSession ==
    /\ reqPc = "none"
    /\ inRegistry
    /\ ~closed
    /\ reqPc' = "got_session"
    /\ idleElapsed' = FALSE
    /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, cleanupTimer, reaperPc, killedWhileLive>>

(*
 * SessionState::send_request inserts into pending_requests (server.rs:723, 802-811).
 *
 * Current code (FixCloseGuard = FALSE): insert_pending_request does not check self.closed,
 * so a concurrent fail()/shutdown() that already drained pending_requests leaves this
 * request stuck in pending_requests forever if the backend send completes or returns None.
 * Fixed code   (FixCloseGuard = TRUE):  rejects insert if session is closed.
 *)
HttpInsertPending ==
    /\ reqPc = "got_session"
    /\ IF FixCloseGuard /\ closed THEN
           reqPc' = "done"
       ELSE
           reqPc' = "pending"
    /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, cleanupTimer, reaperPc, idleElapsed, killedWhileLive>>

(*
 * Backend replies to an in-flight request while the session is still open (server.rs:932-946).
 *)
HttpComplete ==
    /\ reqPc = "pending"
    /\ ~closed
    /\ reqPc' = "done"
    /\ UNCHANGED <<inRegistry, closed, activeStream, nextStreamId, droppedStreams, cleanupTimer, reaperPc, idleElapsed, killedWhileLive>>

(*
 * SessionState::fail (server.rs:985-1009): marks closed, removes from registry, cancels
 * legacy cleanup, drops active stream, and drains pending_requests.
 *)
BackendFail ==
    /\ ~closed
    /\ closed' = TRUE
    /\ inRegistry' = FALSE
    /\ activeStream' = 0
    /\ cleanupTimer' = IF cleanupTimer = "armed" THEN "none" ELSE cleanupTimer
    /\ reqPc' = IF reqPc = "pending" THEN "done" ELSE reqPc
    /\ UNCHANGED <<nextStreamId, droppedStreams, reaperPc, idleElapsed, killedWhileLive>>

Next ==
    \/ OpenGetStream
    \/ ClientDisconnectStream
    \/ \E s \in 1..MaxStreams : RunDropCleanupTask(s)
    \/ LegacyCleanupFire
    \/ TickIdle
    \/ ReaperCheckIdle
    \/ ReaperRemoveAndShutdown
    \/ HttpLookupSession
    \/ HttpInsertPending
    \/ HttpComplete
    \/ BackendFail

Spec == Init /\ [][Next]_vars

(* Safety invariants *)

\* Neither the legacy reconnect cleanup timer nor the idle reaper may kill an active session.
NoKillLiveSession == ~killedWhileLive

\* A closed session must never have a pending request waiting for a backend response that cannot arrive.
NoHungRequestAfterClose == ~(closed /\ reqPc = "pending")

=============================================================================
