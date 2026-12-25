#!/usr/bin/env bash
# Phase 6: full regression in one command.
#
#   scripts/regression.sh            # Debug(ASan+UBSan) + TSan + Release + RTL + replay + chaos
#   CONFIGS="Release" scripts/regression.sh
#
# For every build type: configure, build (warnings are counted from a clean rebuild of the
# project's own sources), run ctest (Phase 0-6 incl. RTL co-sim + RTL lint when Verilator is
# installed, and the Phase 6 chaos suite), then a deterministic-replay check (the same recording
# + config run twice through the queue backtester must give the same SHA-256).
# Then no process of this build directory and no run directory of a test may be left. (What a failed test
# keeps is in <build dir>/test-failures, at most 64 MB per test program, until the next failure of that test
# or the next regression.)
# Ctrl-C or kill: ends its own processes, waits until they have cleaned up, exit 130.
# Writes regression_summary.md in the repo root; exit 0 iff everything passed.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIGS="${CONFIGS:-Debug TSan Release}"
JOBS="${JOBS:-$(sysctl -n hw.ncpu 2>/dev/null || nproc)}"
# Tests at a time: half the cores. A node test starts about 12 processes of its own. With one job per
# core (8 cores, TSan) healthy processes missed the 250 ms heartbeat and the watchdog killed them, up
# to 69 times in one run: that tests the machine, not the node.
CTEST_JOBS="${CTEST_JOBS:-$((JOBS > 1 ? JOBS / 2 : 1))}"
SUMMARY="$ROOT/regression_summary.md"
overall=0
rows=()

# IPC-05: fail fast if generated schema artifacts drifted from schema/canonical_events.yaml.
if ! python3 "$ROOT/scripts/codegen/gen_schema.py" --check; then
  echo "[FAIL] Schema codegen out of date; run: python3 scripts/codegen/gen_schema.py" >&2
  exit 1
fi

# Every process below $1, by parent pid.
below() {
  local p
  for p in $(ps -axo pid=,ppid= | awk -v parent="$1" '$2 == parent { print $1 }'); do
    echo "$p"
    below "$p"
  done
}
# Processes that run a program of build directory $1.
of_build() {
  ps -axwwo pid=,command= | awk -v dir="$1/" '{ pid = $1; sub(/^ *[0-9]+ +/, ""); sub(/^\/private/, "") }
                                              index($0, dir) == 1 { print pid }'
}
# Tests clean up through their guard (tests/leftovers.hpp), also when they are killed. Give it time, then
# print what is there all the same.
leftovers() {
  local dir="$1" i pids files
  for ((i = 0; i < 60; ++i)); do
    pids=$(of_build "$dir" | tr '\n' ' ')
    files=$(ls "$dir/test-run" 2>/dev/null | tr '\n' ' ')
    [ -z "$pids$files" ] && return 0
    sleep 1
  done
  echo "processes: ${pids:-none} run directories: ${files:-none}"
  return 1
}

# In the background, so that a signal is handled now and not when the command is done.
run() {
  "$@" &
  wait $!
}
bdir=""
aborted() {
  trap '' INT TERM HUP
  echo "regression.sh: stopped, ending its processes" >&2
  local pids
  pids=$(below $$)
  [ -n "$pids" ] && kill -KILL $pids 2>/dev/null
  [ -n "$bdir" ] && ! leftovers "$bdir" >&2 && echo "regression.sh: the above is left in $bdir" >&2
  exit 130
}
trap aborted INT TERM HUP

dir_for() {
  case "$1" in
    Debug) echo "$ROOT/build-debug" ;;
    TSan) echo "$ROOT/build-tsan" ;;
    Release) echo "$ROOT/build-release" ;;
  esac
}

for cfg in $CONFIGS; do
  bdir="$(dir_for "$cfg")"
  t0=$(date +%s)
  # fresh build directory: every translation unit is recompiled, so every warning is seen
  rm -rf "$bdir"
  mkdir -p "$bdir"
  log="$bdir/regression_build.log"
  run cmake -S "$ROOT" -B "$bdir" -G Ninja -DCMAKE_BUILD_TYPE="$cfg" -Wno-dev >"$log" 2>&1
  if run cmake --build "$bdir" -j "$JOBS" >>"$log" 2>&1; then build_ok=1; else build_ok=0; fi
  # warnings from our own sources (Verilator-generated model is compiled with -w)
  warnings=$(grep -E "warning:" "$log" | grep -v "^ld: warning" | grep -c . || true)
  if [ "$cfg" = "TSan" ]; then export TSAN_OPTIONS="halt_on_error=1"; else unset TSAN_OPTIONS; fi
  ctest_log="$bdir/regression_ctest.log"
  if [ "$build_ok" = 1 ]; then
    # parallel: every multi-process test uses its own SHM tag namespace and run directory, and the
    # node drills wait on events (md drain handshake, gate observations), not on fixed sleeps, so
    # they hold under sanitizer slow-down next to each other. CTEST_JOBS=1 = serial.
    run ctest --test-dir "$bdir" --output-on-failure -j "$CTEST_JOBS" >"$ctest_log" 2>&1
    ctest_rc=$?
  else
    ctest_rc=1; echo "build failed" >"$ctest_log"
  fi
  tests_line=$(grep -E "tests passed" "$ctest_log" | tail -1)
  # deterministic replay: same input + config twice -> identical SHA-256
  replay="n/a"
  if [ "$build_ok" = 1 ] && [ -x "$bdir/llts_backtest" ]; then
    rec="$bdir/regression_rec.bin"
    if [ "$cfg" = "Release" ]; then
      steps=200000
      golden=8676b92b72cd755de9caae6710579557b6ab3673ae567e79462916a5706a2549
    else
      steps=50000
      golden=0f43fc67b9d62b9ffa9fc1c7971a4d6bca53b74dd393b9b76138a482049f3891
    fi
    "$bdir/llts_backtest" record --out "$rec" --steps $steps >/dev/null 2>&1
    s1=$("$bdir/llts_backtest" run --in "$rec" --venue L2-prorata --latency measured | sed -n 's/.*sha256=\([0-9a-f]*\).*/\1/p')
    s2=$("$bdir/llts_backtest" run --in "$rec" --venue L2-prorata --latency measured | sed -n 's/.*sha256=\([0-9a-f]*\).*/\1/p')
    if [ "$s1" = "$golden" ] && [ "$s2" = "$golden" ]; then
      replay="identical ${s1:0:16}"
    else
      echo "[$cfg] expected $golden, got '$s1' and '$s2'" >&2
      replay="MISMATCH"
      ctest_rc=1
    fi
    rm -f "$rec"
  fi
  chaos="n/a"
  if [ -f "$bdir/chaos_summary.md" ]; then chaos=$(grep -E "scenarios passed" "$bdir/chaos_summary.md" | tr -d '*'); fi
  if left=$(leftovers "$bdir"); then left="none"; else echo "[$cfg] left behind: $left" >&2; ctest_rc=1; fi
  for kept in "$bdir"/test-failures/*/; do
    [ -d "$kept" ] && echo "[$cfg] a test did not pass, what its nodes wrote: $kept"
  done
  t1=$(date +%s)
  status=PASS
  if [ "$build_ok" != 1 ] || [ "$ctest_rc" != 0 ] || [ "$warnings" != 0 ]; then status=FAIL; overall=1; fi
  rows+=("| $cfg | $build_ok | $warnings | ${tests_line:-none} | $replay | $chaos | $left | $((t1 - t0)) s | $status |")
  echo "[$cfg] build_ok=$build_ok warnings=$warnings | ${tests_line:-no ctest summary} | replay: $replay | chaos: $chaos | left behind: $left | $status"
done

{
  echo "# LLTS regression summary ($(date -u +%Y-%m-%dT%H:%M:%SZ), $(uname -sm))"
  echo
  echo "| Build | Build OK | Warnings | ctest | Deterministic replay | Chaos suite | Left behind | Time | Verdict |"
  echo "|---|---|---|---|---|---|---|---|---|"
  printf '%s\n' "${rows[@]}"
} >"$SUMMARY"
cat "$SUMMARY"
exit $overall
