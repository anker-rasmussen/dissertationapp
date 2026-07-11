#!/usr/bin/env bash
# P4 — onion-depth and warm-devnet axes on the 40-node devnet, n=10.
# hop=2 measures the marginal cost of the extra relay hop; warm mode
# isolates route-table convergence effects from steady-state behaviour.
set -uo pipefail
source "$(dirname "$0")/common.sh"

run_veilid mascot 40 "3 6 10" 10 MPC_ROUTE_HOP_COUNT=2
run_veilid shamir 40 "3 6 10 15" 10 MPC_ROUTE_HOP_COUNT=2

run_veilid mascot 40 "3 6 10" 10 BENCH_DEVNET_MODE=warm
run_veilid shamir 40 "3 6 10 15" 10 BENCH_DEVNET_MODE=warm
