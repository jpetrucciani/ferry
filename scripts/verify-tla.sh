#!/usr/bin/env bash
set -euo pipefail

EVERYSTATE="${EVERYSTATE:-everystate}"
if ! command -v "${EVERYSTATE}" >/dev/null 2>&1; then
  EVERYSTATE="npx --yes everystate"
fi

run_pass() {
  local spec="$1"
  local cfg="${2:-}"
  echo "==> PASS check: ${spec} ${cfg}"
  if [[ -n ${cfg} ]]; then
    ${EVERYSTATE} -workers auto -config "${cfg}" "${spec}"
  else
    ${EVERYSTATE} -workers auto "${spec}"
  fi
}

run_expect_fail() {
  local expected_exit="$1"
  local cfg="$2"
  local spec="$3"
  echo "==> EXPECTED-FAIL check (expect exit ${expected_exit}): ${cfg} (${spec})"
  set +e
  ${EVERYSTATE} -config "${cfg}" "${spec}"
  local rc=$?
  set -e
  if [[ ${rc} -ne ${expected_exit} ]]; then
    echo "error: expected exit ${expected_exit} for ${cfg}, got ${rc}" >&2
    exit 1
  fi
}

# 1. SessionLifecycle (src/server.rs)
run_pass tla/SessionLifecycle.tla
run_expect_fail 12 tla/SessionLifecycleCurrentDropBug.cfg tla/SessionLifecycle.tla
run_expect_fail 12 tla/SessionLifecycleCurrentReaperBug.cfg tla/SessionLifecycle.tla
run_expect_fail 12 tla/SessionLifecycleCurrentCloseBug.cfg tla/SessionLifecycle.tla

# 2. SseReplayDelivery (src/server.rs)
run_pass tla/SseReplayDelivery.tla
run_expect_fail 12 tla/SseReplayDeliveryCurrentDeadlock.cfg tla/SseReplayDelivery.tla
run_expect_fail 12 tla/SseReplayDeliveryCurrentOrderDup.cfg tla/SseReplayDelivery.tla
run_expect_fail 12 tla/SseReplayDeliveryCurrentDupBug.cfg tla/SseReplayDelivery.tla

# 3. TransportRetryAndProbe (src/transport.rs + src/retry.rs)
run_pass tla/TransportRetryAndProbe.tla
run_expect_fail 12 tla/TransportRetryAndProbeCurrentLeak.cfg tla/TransportRetryAndProbe.tla
run_expect_fail 12 tla/TransportRetryAndProbeCurrentFailureLeak.cfg tla/TransportRetryAndProbe.tla
run_expect_fail 12 tla/TransportRetryAndProbeBrokenRetry502.cfg tla/TransportRetryAndProbe.tla
run_expect_fail 12 tla/TransportRetryAndProbeBrokenRetryTimeout.cfg tla/TransportRetryAndProbe.tla

echo "All TLA+ checks passed (3 fixed specs verified, 10 bug/mutation checks confirmed)."
