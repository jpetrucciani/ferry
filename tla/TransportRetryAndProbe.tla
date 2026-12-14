------------------------- MODULE TransportRetryAndProbe -------------------------
(*
 * Formal model of ferry client transport retry safety and AutoTransport probe/fallback
 * lifecycle (`src/transport.rs` and `src/retry.rs`).
 *
 * Maps each action to the exact Rust implementation at commit 3cd1d64:
 *   Part A - Retry At-Most-Once (StreamableHttpTransport::send_internal, transport.rs:278-384; retry.rs:11-34):
 *     - SendConnectFail:   send_once fails before delivery (is_undelivered_error = true -> retry)
 *     - SendHttp503:       remote refuses request before acting (is_retryable_post_status = true -> retry)
 *     - SendHttp200:       remote executes request and replies 200 OK
 *     - SendHttp502Or504:  remote may have executed request; upstream gateway returns 502/504
 *     - SendTimeout:       remote may have executed request; client times out
 *
 *   Part B - AutoTransport Probe/Fallback/Shutdown (transport.rs:148-197, 578-682):
 *     - ProbeStart:           AutoTransport::send(initialize) starts Streamable HTTP probe
 *     - ProbeHttpSuccess:     send_initial_probe succeeds, starts GET listener, installs resolved
 *     - ProbeHttpFallback:    send_initial_probe gets 400/404/405 -> falls back to legacy SSE
 *     - LegacyConnectSuccess: SseTransport::connect spawns SSE listener task and gets endpoint
 *     - LegacySendSuccess:    SseTransport::send(initialize) succeeds and installs resolved
 *     - LegacySendFail:       SseTransport::send(initialize) fails after connect() spawned listener
 *     - CallShutdown:         AutoTransport::shutdown() called concurrently or after probe
 *
 * Run commands:
 *   everystate tla/TransportRetryAndProbe.tla
 *   everystate -config tla/TransportRetryAndProbeCurrentLeak.cfg tla/TransportRetryAndProbe.tla
 *   everystate -config tla/TransportRetryAndProbeBrokenRetry502.cfg tla/TransportRetryAndProbe.tla
 *   everystate -config tla/TransportRetryAndProbeBrokenRetryTimeout.cfg tla/TransportRetryAndProbe.tla
 *)

EXTENDS Naturals

CONSTANTS
    MaxRetries,
    RetryOn502,
    RetryOnTimeout,
    FixProbeCleanup

VARIABLES
    \* Part A: Non-idempotent tool call retry state
    attempt,          \* 0..MaxRetries
    reqState,         \* "sending" | "succeeded" | "failed"
    serverExecs,      \* 0..(MaxRetries + 1): number of times server executed the tool call

    \* Part B: AutoTransport probe/fallback/shutdown state
    probePc,          \* "init" | "probing_http" | "fallback_connecting" | "fallback_sending" | "resolved" | "failed"
    resolvedKind,     \* "none" | "http" | "sse"
    shutdownCalled,   \* BOOLEAN: AutoTransport::shutdown() has been invoked
    activeListeners   \* 0..2: running background SSE listener tasks

vars == <<
    attempt, reqState, serverExecs,
    probePc, resolvedKind, shutdownCalled, activeListeners
>>

TypeOK ==
    /\ attempt \in 0..MaxRetries
    /\ reqState \in {"sending", "succeeded", "failed"}
    /\ serverExecs \in 0..(MaxRetries + 1)
    /\ probePc \in {"init", "probing_http", "fallback_connecting", "fallback_sending", "resolved", "failed"}
    /\ resolvedKind \in {"none", "http", "sse"}
    /\ shutdownCalled \in BOOLEAN
    /\ activeListeners \in 0..2

Init ==
    /\ attempt = 0
    /\ reqState = "sending"
    /\ serverExecs = 0
    /\ probePc = "init"
    /\ resolvedKind = "none"
    /\ shutdownCalled = FALSE
    /\ activeListeners = 0

(* ---- Part A: Tool call retry loop (transport.rs:283-381, retry.rs:11-34) ---- *)

\* Connection refused / DNS failure: request never reached server.
SendConnectFail ==
    /\ reqState = "sending"
    /\ IF attempt < MaxRetries THEN
           attempt' = attempt + 1 /\ UNCHANGED reqState
       ELSE
           reqState' = "failed" /\ UNCHANGED attempt
    /\ UNCHANGED <<serverExecs, probePc, resolvedKind, shutdownCalled, activeListeners>>

\* HTTP 503 Service Unavailable: server refused before acting on message.
SendHttp503 ==
    /\ reqState = "sending"
    /\ IF attempt < MaxRetries THEN
           attempt' = attempt + 1 /\ UNCHANGED reqState
       ELSE
           reqState' = "failed" /\ UNCHANGED attempt
    /\ UNCHANGED <<serverExecs, probePc, resolvedKind, shutdownCalled, activeListeners>>

\* HTTP 200 OK: server executed tool call once.
SendHttp200 ==
    /\ reqState = "sending"
    /\ serverExecs' = serverExecs + 1
    /\ reqState' = "succeeded"
    /\ UNCHANGED <<attempt, probePc, resolvedKind, shutdownCalled, activeListeners>>

\* HTTP 502 / 504: upstream server may already have executed the tool call.
SendHttp502Or504 ==
    /\ reqState = "sending"
    /\ serverExecs' = serverExecs + 1
    /\ IF RetryOn502 /\ attempt < MaxRetries THEN
           attempt' = attempt + 1 /\ UNCHANGED reqState
       ELSE
           reqState' = "failed" /\ UNCHANGED attempt
    /\ UNCHANGED <<probePc, resolvedKind, shutdownCalled, activeListeners>>

\* Request/response timeout: server may already have executed the tool call.
SendTimeout ==
    /\ reqState = "sending"
    /\ serverExecs' = serverExecs + 1
    /\ IF RetryOnTimeout /\ attempt < MaxRetries THEN
           attempt' = attempt + 1 /\ UNCHANGED reqState
       ELSE
           reqState' = "failed" /\ UNCHANGED attempt
    /\ UNCHANGED <<probePc, resolvedKind, shutdownCalled, activeListeners>>

(* ---- Part B: AutoTransport probe, fallback, and shutdown (transport.rs:148-197) ---- *)

ProbeStart ==
    /\ probePc = "init"
    /\ ~(FixProbeCleanup /\ shutdownCalled)
    /\ probePc' = "probing_http"
    /\ UNCHANGED <<attempt, reqState, serverExecs, resolvedKind, shutdownCalled, activeListeners>>

ProbeHttpSuccess ==
    /\ probePc = "probing_http"
    /\ IF FixProbeCleanup /\ shutdownCalled THEN
           \* Fixed: detects concurrent shutdown and shuts down streamable before returning
           /\ probePc' = "failed"
           /\ UNCHANGED <<resolvedKind, activeListeners>>
       ELSE
           /\ probePc' = "resolved"
           /\ resolvedKind' = "http"
           /\ activeListeners' = activeListeners + 1
    /\ UNCHANGED <<attempt, reqState, serverExecs, shutdownCalled>>

ProbeHttpFallback ==
    /\ probePc = "probing_http"
    /\ probePc' = "fallback_connecting"
    /\ UNCHANGED <<attempt, reqState, serverExecs, resolvedKind, shutdownCalled, activeListeners>>

\* legacy.connect().await? succeeds (transport.rs:176): spawns background SSE listener task.
LegacyConnectSuccess ==
    /\ probePc = "fallback_connecting"
    /\ probePc' = "fallback_sending"
    /\ activeListeners' = activeListeners + 1
    /\ UNCHANGED <<attempt, reqState, serverExecs, resolvedKind, shutdownCalled>>

\* legacy.send(message).await? succeeds (transport.rs:177-188).
LegacySendSuccess ==
    /\ probePc = "fallback_sending"
    /\ IF FixProbeCleanup /\ shutdownCalled THEN
           /\ probePc' = "failed"
           /\ activeListeners' = activeListeners - 1
           /\ UNCHANGED resolvedKind
       ELSE
           /\ probePc' = "resolved"
           /\ resolvedKind' = "sse"
           /\ UNCHANGED activeListeners
    /\ UNCHANGED <<attempt, reqState, serverExecs, shutdownCalled>>

\* legacy.send(message).await? returns Err (transport.rs:177).
\* Current code (FixProbeCleanup = FALSE) returns Err via `?` WITHOUT calling legacy.shutdown()!
LegacySendFail ==
    /\ probePc = "fallback_sending"
    /\ probePc' = "failed"
    /\ activeListeners' = IF FixProbeCleanup THEN activeListeners - 1 ELSE activeListeners
    /\ UNCHANGED <<attempt, reqState, serverExecs, resolvedKind, shutdownCalled>>

\* AutoTransport::shutdown() (transport.rs:191-196).
CallShutdown ==
    /\ ~shutdownCalled
    /\ shutdownCalled' = TRUE
    /\ activeListeners' = IF resolvedKind # "none" THEN 0 ELSE activeListeners
    /\ UNCHANGED <<attempt, reqState, serverExecs, probePc, resolvedKind>>

Next ==
    \/ SendConnectFail
    \/ SendHttp503
    \/ SendHttp200
    \/ SendHttp502Or504
    \/ SendTimeout
    \/ ProbeStart
    \/ ProbeHttpSuccess
    \/ ProbeHttpFallback
    \/ LegacyConnectSuccess
    \/ LegacySendSuccess
    \/ LegacySendFail
    \/ CallShutdown

Spec == Init /\ [][Next]_vars

(* Safety invariants *)

\* A non-idempotent tool call is never executed more than once on the remote server.
ExecutedAtMostOnce == serverExecs <= 1

\* If the AutoTransport probe fails, no background SSE listener task is left running.
NoLeakedListenerAfterFailure == (probePc = "failed") => (activeListeners = 0)

\* After shutdown completes and any in-flight probe settles, no background listener remains running.
NoLeakedListenerAfterShutdown ==
    (shutdownCalled /\ probePc \in {"resolved", "failed"}) => (activeListeners = 0)

=============================================================================
