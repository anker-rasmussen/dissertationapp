#!/usr/bin/env bash
# P1 — direct-TCP baseline + netem latency injection.
# Runs the localhost MP-SPDZ benchmark at n=30 per cell, then repeats under
# tc-netem one-way delays on lo (9/18/36 ms → RTT ≈ 18/36/72 ms), decomposing
# the Veilid overhead factor into latency vs overlay processing.
# Requires passwordless sudo for tc (checked by netem.sh before starting).
set -uo pipefail
source "$(dirname "$0")/common.sh"

cd "$MARKET_DIR"
export BENCH_ITERS="${BENCH_ITERS:-30}"
export BENCH_OUT="$DIRECT_OUT"
export NETEM_DELAYS_MS="${NETEM_DELAYS_MS:-0 9 18 36}"

bash scripts/bench/netem.sh
