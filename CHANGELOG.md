# Changelog

All notable changes to `ferry` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.0.3] - 2026-12-14

### Added

- **Serve session capacity limit (`--max-sessions` / `FERRY_SERVE_MAX_SESSIONS` / `serve.max_sessions`)** (`src/cli.rs`, `src/config.rs`, `src/server.rs`):
  - Caps concurrent serve-mode sessions (default `128`), returning HTTP `503 Service Unavailable` when reached to prevent unbounded child-process spawning.
- **TLA+ formal verification suite (`everystate`)** (`tla/`, `scripts/verify-tla.sh`, `docs/VERIFICATION.md`):
  - Exhaustively models `SessionLifecycle`, `SseReplayDelivery`, and `TransportRetryAndProbe` with 3 verified fixed specs and 10 bug-reproduction / mutation-kill configurations.
- **Automated CI, changelog validation, and version-bump GitHub Release pipeline** (`.github/workflows/ci.yml`, `.github/workflows/release.yml`, `CHANGELOG.md`):
  - Runs `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, cross-platform `--locked` tests, TLA+ verification, and `Cargo.toml` / `CHANGELOG.md` sync checks.
  - Builds static Linux musl (`x86_64`, `aarch64`), macOS (`aarch64-apple-darwin`), and Windows (`x86_64-pc-windows-msvc`) release artifacts with `SHA256SUMS.txt` and atomically creates `v<version>` tags on `Cargo.toml` version bumps.

### Changed

- **Crate safety & release optimization** (`Cargo.toml`, `src/lib.rs`, `src/main.rs`, `src/protocol.rs`):
  - Added `#![forbid(unsafe_code)]`, `default-run = "ferry"`, `[profile.release]` (`lto = "fat"`, `codegen-units = 1`, `strip = true`), and consolidated shared MCP header/protocol helpers.
- **Nix dev shell linker hygiene** (`default.nix`):
  - Removed host-polluting `mingw` packages from Linux `buildInputs` so native `cargo test` links against Linux libc/libm without `NIX_LDFLAGS` collisions.

### Fixed

- **Cancel-safe, bounded stdio JSON-RPC framing** (`src/stdio.rs`, `src/main.rs`):
  - Replaced non-cancel-safe local `read_line` buffers inside `tokio::select!` with a persistent cancel-safe bounded reader (`64 MiB` cap) so large stdin frames are never corrupted or dropped during concurrent server events.
  - Tracked spawned proxy request tasks in a `JoinSet` and ensured `transport.shutdown().await` runs even on fatal transport errors.
- **Serve SSE delivery deadlock, ordering, and duplicate replay races** (`src/server.rs`, `tla/SseReplayDelivery.tla`):
  - Unified event sequencing, `replay_history`, `queued_messages`, and `active_get_stream` behind a single mutex and moved replay/queued draining into a per-stream prefix buffer inside `SseEventStream::poll_next`, eliminating the `> 256` queued-message deadlock, out-of-order publishes, and duplicate `Last-Event-ID` replays.
- **Serve session lifecycle races & graceful shutdown hang** (`src/server.rs`, `tla/SessionLifecycle.tla`):
  - Scoped `SseDropAction` by `stream_id` so dropping a replaced legacy SSE stream never schedules cleanup against a live reconnected session.
  - Made idle-reaper eligibility checks and session close atomic, guarded `insert_pending_request` against closed sessions, and updated `last_activity` when requests finish and streams disconnect.
  - Wired `SessionRegistry::shutdown_all()` into `server::run` graceful shutdown and downgraded `start_stdio_tasks` to `Weak<SessionState>` so SIGINT/SIGTERM closes open SSE streams and reaps stdio backends cleanly.
  - Spawned legacy `POST /messages` relay sends asynchronously with an RAII drop guard so slow tool calls do not time out legacy POST clients.
  - Mapped concurrent duplicate JSON-RPC request IDs cleanly to HTTP `409 Conflict` instead of `502 Bad Gateway`, and restricted `protocolVersion` updates to the `initialize` response ID.
- **Client transport probe leaks, SSE listener handling, and parser fixes** (`src/transport.rs`, `src/sse.rs`, `src/retry.rs`, `tla/TransportRetryAndProbe.tla`):
  - Cleaned up `AutoTransport` fallback listeners on `legacy.send` errors and concurrent `shutdown()`.
  - Made `SseTransport::connect()` fail immediately on fatal listener errors instead of hanging for the full timeout, failed fast on non-retryable 4xx SSE statuses, stopped infinite reconnect spins on consecutive read errors, and handled POST SSE stream errors without hanging callers.
  - Made `Content-Type` matching case-insensitive, percent-encoded SOCKS5 credentials, preserved standalone `retry:` SSE frames, stripped leading UTF-8 BOMs, replaced O(N²) `Vec::drain` in `SseParser::next_line` with a cursor, and clamped server `retry:` hints and random jitter using `getrandom`.
- **Configuration & logging polish** (`src/config.rs`, `src/error.rs`, `src/logging.rs`):
  - Scoped TOML `${VAR}` interpolation to the active mode (`client` vs `[serve]`), treated empty `FERRY_CONFIG=""` as unset, preserved underscores in explicit CLI/TOML header names, validated `http`/`https` URL schemes, and gated stderr ANSI colors on `IsTerminal`.

### Security

- **Constant-time authentication & transport isolation** (`src/server.rs`, `src/protocol.rs`, `src/error.rs`):
  - Switched bearer token and required auth header checks to constant-time comparison with precomputed expected values and duplicate-header rejection.
  - Isolated legacy SSE sessions from Streamable HTTP endpoints, enforced `MCP-Protocol-Version` on `DELETE /mcp`, and redacted raw passwords/headers from configuration error messages.

## [0.0.2] - 2026-10-12

### Changed

- **Request handling and serve session hardening** (`src/main.rs`, `src/server.rs`, `src/transport.rs`, `src/retry.rs`):
  - Hardened concurrent request forwarding, retry refusal classification, idle session reaping, and MCP protocol version handling.

## [0.0.1] - 2026-04-13

### Added

- **Serve mode for HTTP/SSE tunneling (`ferry serve`)** (`src/server.rs`, `src/cli.rs`, `src/config.rs`, `tests/`):
  - Added `stdio` and `relay` backends exposing Streamable HTTP (`/mcp`), legacy SSE (`/sse`, `/messages`), and `/health`, with `Last-Event-ID` replay, origin filtering, and bearer/header authentication.

## [0.0.0] - 2026-03-13

### Added

- **Initial MCP stdio-to-HTTP proxy** (`src/main.rs`, `src/transport.rs`, `src/sse.rs`, `src/config.rs`):
  - Added `auto`, `streamable-http`, and legacy `sse` client transports, optional `socks5h://` proxying, TOML/env/CLI configuration precedence, and Nix build scaffolding.
