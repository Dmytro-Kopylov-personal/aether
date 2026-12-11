#!/usr/bin/env bash
# -------------------------------------------------------------------
# Aether — overnight fuzzing script
#
# Runs all 5 fuzz targets for extended durations.
# Usage:
#   ./scripts/fuzz-overnight.sh [seconds_per_target]
#
# Default: 3600 seconds (1 hour) per target = ~5 hours total.
# For a true overnight run:
#   ./scripts/fuzz-overnight.sh 28800   # 8 hours each
# -------------------------------------------------------------------
set -euo pipefail

DURATION="${1:-3600}"
NIGHTLY="cargo +nightly"
OUTDIR="fuzz/results/$(date +%Y-%m-%d_%H%M%S)"
mkdir -p "$OUTDIR"

TARGETS=(
    remaining_length
    packet_parse
    full_pipeline
    config_yaml
    session_create
)

echo "=== Aether overnight fuzz ==="
echo "Start:    $(date)"
echo "Duration: ${DURATION}s per target"
echo "Targets:  ${TARGETS[*]}"
echo "Output:   ${OUTDIR}"
echo

total_crashes=0
declare -a crashed_targets

for target in "${TARGETS[@]}"; do
    echo "--- Fuzzing ${target} (${DURATION}s) ---"
    dict="fuzz/dict/${target}.dict"
    dict_arg=""
    if [[ -f "$dict" ]]; then
        dict_arg="-dict=${dict}"
        echo "  Dict: ${dict}"
    fi

    set +e
    ${NIGHTLY} fuzz run "$target" -- \
        -max_total_time="${DURATION}" \
        ${dict_arg} \
        -artifact_prefix="${OUTDIR}/${target}_" \
        2>&1 | tee "${OUTDIR}/${target}.log"
    exit_code=$?
    set -e

    if [[ $exit_code -ne 0 ]]; then
        echo "  !! CRASH DETECTED in ${target} (exit ${exit_code})"
        crashed_targets+=("$target")
        total_crashes=$((total_crashes + 1))
    else
        echo "  OK: ${target} completed without crashes"
    fi
    echo
done

echo "=== Summary ==="
echo "End:       $(date)"
echo "Crashes:   ${total_crashes}"
echo "Output:    ${OUTDIR}"

if [[ $total_crashes -gt 0 ]]; then
    echo "Crashed targets: ${crashed_targets[*]}"
    echo "Crash artifacts:"
    find "$OUTDIR" -name '*crash*' -type f 2>/dev/null || true
    exit 1
else
    echo "All targets clean."
fi
