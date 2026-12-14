# Formal Verification Ledger

`ferry` uses [TLA+](https://lamport.azurewebsites.net/tla/tla.html) specifications model-checked with [`everystate`](https://www.npmjs.com/package/everystate) to exhaustively verify concurrency, delivery ordering, retry safety, and session lifecycle invariants across all interleavings.

## Audited State Machines

| #   | State Machine                                                                                            | Source                                                                   | Risk     | Outcome                                                                                                                                                                                | Spec                                                                |
| --- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| 1   | Serve Session Lifecycle (`SessionState`, legacy SSE drop cleanup, idle reaper, post-close request guard) | [src/server.rs](../src/server.rs)                                        | Critical | Caught 3 real bugs (legacy reconnect killed by old stream drop, idle reaper TOCTOU, post-close `insert_pending_request` hang); all fixed and verified                                  | [tla/SessionLifecycle.tla](../tla/SessionLifecycle.tla)             |
| 2   | Serve SSE Queuing, Delivery & `Last-Event-ID` Replay (`open_get_stream`, `queue_sse_message`)            | [src/server.rs](../src/server.rs)                                        | Critical | Caught 3 real bugs (guaranteed deadlock when queued > channel capacity, out-of-order delivery, duplicate replay on reconnect); all fixed and verified                                  | [tla/SseReplayDelivery.tla](../tla/SseReplayDelivery.tla)           |
| 3   | Client Transport Retry Policy & `AutoTransport` Probe/Fallback Cleanup                                   | [src/transport.rs](../src/transport.rs), [src/retry.rs](../src/retry.rs) | High     | Confirmed `ExecutedAtMostOnce` holds under current retry policy (503 + connect errors only); caught 2 real listener-leak bugs in `AutoTransport` fallback/shutdown; fixed and verified | [tla/TransportRetryAndProbe.tla](../tla/TransportRetryAndProbe.tla) |

---

## 1. `SessionLifecycle` ([tla/SessionLifecycle.tla](../tla/SessionLifecycle.tla))

### Code Mapping

| TLA+ Action                                                | Rust Code                                                                                                                |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `OpenGetStream`                                            | `get_legacy_sse_handler` + `SessionState::open_get_stream` (`src/server.rs`)                                             |
| `ClientDisconnectStream`                                   | Client closing SSE stream → `SseEventStream::drop` (`src/server.rs`)                                                     |
| `RunDropCleanupTask(s)`                                    | Spawned drop task calling `SessionState::on_stream_dropped(stream_id)` (`src/server.rs`)                                 |
| `LegacyCleanupFire`                                        | `LEGACY_SESSION_RECONNECT_GRACE` expiry → `try_close_if_no_active_stream` + `finalize_shutdown(false)` (`src/server.rs`) |
| `ReaperCheckIdle` / `ReaperRemoveAndShutdown`              | `SessionRegistry::spawn_idle_reaper` → `try_close_if_idle` + `finalize_shutdown(true)` (`src/server.rs`)                 |
| `HttpLookupSession` / `HttpInsertPending` / `HttpComplete` | `post_*_handler` → `SessionState::insert_pending_request` → `handle_backend_message` (`src/server.rs`)                   |
| `BackendFail`                                              | `SessionState::fail` (`src/server.rs`)                                                                                   |

### Properties Checked

- `TypeOK`: Domain invariant on all state variables.
- `NoKillLiveSession`: Neither legacy disconnect cleanup nor the idle reaper ever shuts down a session with an active SSE stream, in-flight request, or fresh activity.
- `NoHungRequestAfterClose`: A closed session never has a pending request stuck waiting for a response (`~(closed /\ reqPc = "pending")`).

### Model-Checking & Bug-Reproduction Results

| Config                                                                              | Bounds & Flags                   | Exit | Violated Property         | Generated / Distinct | Depth | Verdict                              |
| ----------------------------------------------------------------------------------- | -------------------------------- | ---: | ------------------------- | -------------------: | ----: | ------------------------------------ |
| [SessionLifecycle.cfg](../tla/SessionLifecycle.cfg)                                 | `MaxStreams=2`, all fixes `TRUE` |  `0` | —                         |            390 / 140 |     9 | Pass                                 |
| [SessionLifecycleCurrentDropBug.cfg](../tla/SessionLifecycleCurrentDropBug.cfg)     | `FixDropStreamId=FALSE`          | `12` | `NoKillLiveSession`       |              32 / 25 |     4 | Mutation killed (bug caught & fixed) |
| [SessionLifecycleCurrentReaperBug.cfg](../tla/SessionLifecycleCurrentReaperBug.cfg) | `FixReaperAtomic=FALSE`          | `12` | `NoKillLiveSession`       |            240 / 125 |     6 | Mutation killed (bug caught & fixed) |
| [SessionLifecycleCurrentCloseBug.cfg](../tla/SessionLifecycleCurrentCloseBug.cfg)   | `FixCloseGuard=FALSE`            | `12` | `NoHungRequestAfterClose` |              69 / 44 |     4 | Mutation killed (bug caught & fixed) |

---

## 2. `SseReplayDelivery` ([tla/SseReplayDelivery.tla](../tla/SseReplayDelivery.tla))

### Code Mapping

| TLA+ Action                                                                                  | Rust Code                                                                               |
| -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `PubAtomic` (fixed) / `PubAllocSeq` + `PubPushHistory` + `PubDeliver` (buggy)                | `SessionState::queue_sse_message` (`src/server.rs`)                                     |
| `OpenAtomic` (fixed) / `OpenInstall` + `OpenSnapshot` + `OpenSendOne` + `OpenFinish` (buggy) | `SessionState::open_get_stream` (`src/server.rs`)                                       |
| `ClientRead`                                                                                 | `SseEventStream::poll_next` draining `prefix` before `ReceiverStream` (`src/server.rs`) |
| `ClientDisconnect`                                                                           | Client closing GET SSE connection                                                       |

### Properties Checked

- `TypeOK`: Domain and channel-capacity (`Len(chan) <= ChannelCap`) invariants.
- `NoOpenDeadlock`: `open_get_stream` never blocks sending into a full channel before returning `receiver`.
- `NoDuplicateOnStream`: No event sequence number is delivered twice on the same stream.
- `StrictlyIncreasingDelivery`: Sequence numbers delivered to the client are strictly increasing.

### Model-Checking & Bug-Reproduction Results

| Config                                                                              | Bounds & Flags                                                           | Exit | Violated Property            | Generated / Distinct | Depth | Verdict                              |
| ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------ | ---: | ---------------------------- | -------------------: | ----: | ------------------------------------ |
| [SseReplayDelivery.cfg](../tla/SseReplayDelivery.cfg)                               | `MaxEvents=3, ChannelCap=2, QueueLimit=3, MaxOpens=2`, both fixes `TRUE` |  `0` | —                            |            208 / 122 |    10 | Pass                                 |
| [SseReplayDeliveryCurrentDeadlock.cfg](../tla/SseReplayDeliveryCurrentDeadlock.cfg) | `FixPrefixStream=FALSE`                                                  | `12` | `NoOpenDeadlock`             |              35 / 30 |     6 | Mutation killed (bug caught & fixed) |
| [SseReplayDeliveryCurrentOrderDup.cfg](../tla/SseReplayDeliveryCurrentOrderDup.cfg) | `FixAtomicOpenAndSeq=FALSE`                                              | `12` | `StrictlyIncreasingDelivery` |        2,417 / 1,336 |    11 | Mutation killed (bug caught & fixed) |
| [SseReplayDeliveryCurrentDupBug.cfg](../tla/SseReplayDeliveryCurrentDupBug.cfg)     | `FixAtomicOpenAndSeq=FALSE`                                              | `12` | `NoDuplicateOnStream`        |        7,860 / 4,149 |    14 | Mutation killed (bug caught & fixed) |

---

## 3. `TransportRetryAndProbe` ([tla/TransportRetryAndProbe.tla](../tla/TransportRetryAndProbe.tla))

### Code Mapping

| TLA+ Action                                                                                                                                | Rust Code                                                                                      |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------- |
| `SendConnectFail` / `SendHttp503` / `SendHttp200` / `SendHttp502Or504` / `SendTimeout`                                                     | `StreamableHttpTransport::send_internal` (`src/transport.rs`) & `src/retry.rs`                 |
| `ProbeStart` / `ProbeHttpSuccess` / `ProbeHttpFallback` / `LegacyConnectSuccess` / `LegacySendSuccess` / `LegacySendFail` / `CallShutdown` | `AutoTransport::send`, `AutoTransport::shutdown`, `SseTransport::connect` (`src/transport.rs`) |

### Properties Checked

- `TypeOK`: Domain invariant on retry counters, execution count, probe state, and active listeners.
- `ExecutedAtMostOnce`: A non-idempotent MCP tool call is executed at most once (`serverExecs <= 1`) on the remote server.
- `NoLeakedListenerAfterFailure`: A failed `AutoTransport` probe leaves zero background SSE listener tasks running.
- `NoLeakedListenerAfterShutdown`: After `AutoTransport::shutdown()` completes and any in-flight probe settles, zero listeners remain running.

### Model-Checking & Mutation-Kill Results

| Config                                                                                              | Bounds & Flags                                                               | Exit | Violated Property               | Generated / Distinct | Depth | Verdict                              |
| --------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- | ---: | ------------------------------- | -------------------: | ----: | ------------------------------------ |
| [TransportRetryAndProbe.cfg](../tla/TransportRetryAndProbe.cfg)                                     | `MaxRetries=2, RetryOn502=FALSE, RetryOnTimeout=FALSE, FixProbeCleanup=TRUE` |  `0` | —                               |            391 / 140 |     9 | Pass                                 |
| [TransportRetryAndProbeCurrentLeak.cfg](../tla/TransportRetryAndProbeCurrentLeak.cfg)               | `FixProbeCleanup=FALSE`                                                      | `12` | `NoLeakedListenerAfterShutdown` |              85 / 40 |     4 | Mutation killed (bug caught & fixed) |
| [TransportRetryAndProbeCurrentFailureLeak.cfg](../tla/TransportRetryAndProbeCurrentFailureLeak.cfg) | `FixProbeCleanup=FALSE`                                                      | `12` | `NoLeakedListenerAfterFailure`  |             156 / 69 |     5 | Mutation killed (bug caught & fixed) |
| [TransportRetryAndProbeBrokenRetry502.cfg](../tla/TransportRetryAndProbeBrokenRetry502.cfg)         | `RetryOn502=TRUE`                                                            | `12` | `ExecutedAtMostOnce`            |              20 / 16 |     3 | Mutation killed                      |
| [TransportRetryAndProbeBrokenRetryTimeout.cfg](../tla/TransportRetryAndProbeBrokenRetryTimeout.cfg) | `RetryOnTimeout=TRUE`                                                        | `12` | `ExecutedAtMostOnce`            |              22 / 18 |     3 | Mutation killed                      |

---

## Assumptions, Bounds, and Scope

- Models are checked exhaustively at finite bounds (`MaxStreams = 2`, `MaxEvents = 3`, `ChannelCap = 2`, `QueueLimit = 3`, `MaxOpens = 2`, `MaxRetries = 2`).
- Verification covers the abstracted concurrency and retry protocols; HTTP wire serialization, JSON-RPC schema validation, OS process signals, and TLS/SOCKS5 networking are covered by unit and integration tests under `src/` and `tests/`.

## Running Verification

```bash
./scripts/verify-tla.sh
```
