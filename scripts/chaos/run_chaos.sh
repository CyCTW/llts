#!/usr/bin/env bash
# Phase 6: one-click chaos suite. Builds llts_chaos (Release by default), runs all 21
# production-disaster scenarios and prints / writes the summary table.
#
#   scripts/chaos/run_chaos.sh                  # Release build in build-release/
#   BUILD_TYPE=Debug scripts/chaos/run_chaos.sh # ASan+UBSan build in build-debug/
#   scripts/chaos/run_chaos.sh --only S04,S10   # subset
#
# Outputs: <build>/chaos_summary.md and <build>/chaos_summary.json; exit 0 iff all pass.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BUILD_TYPE="${BUILD_TYPE:-Release}"
case "$BUILD_TYPE" in
  Release) BUILD_DIR="${BUILD_DIR:-$ROOT/build-release}" ;;
  Debug)   BUILD_DIR="${BUILD_DIR:-$ROOT/build-debug}" ;;
  TSan)    BUILD_DIR="${BUILD_DIR:-$ROOT/build-tsan}"; export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=1}" ;;
  *) echo "unknown BUILD_TYPE $BUILD_TYPE" >&2; exit 2 ;;
esac
cmake -S "$ROOT" -B "$BUILD_DIR" -G Ninja -DCMAKE_BUILD_TYPE="$BUILD_TYPE" -Wno-dev >/dev/null
cmake --build "$BUILD_DIR" --target llts_chaos llts_node >/dev/null
"$BUILD_DIR/llts_chaos" --json "$BUILD_DIR/chaos_summary.json" --md "$BUILD_DIR/chaos_summary.md" "$@"
