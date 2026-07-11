#!/usr/bin/env bash
# P0 — smoke stage: validates the full pipeline before committing hours of
# campaign time. Both protocols, 40-node devnet, N=3, 2 cold + 1 warm trial.
# Writes to a scratch CSV (not the canonical dataset).
set -uo pipefail
source "$(dirname "$0")/common.sh"

export BENCH_OUT="$MARKET_DIR/bench-results/smoke_p0.csv"

run_veilid mascot 40 3 2
run_veilid shamir 40 3 2
run_veilid mascot 40 3 3 BENCH_DEVNET_MODE=warm
run_veilid shamir 40 3 3 BENCH_DEVNET_MODE=warm

echo "=== P0 results ==="
column -t -s, "$BENCH_OUT"
