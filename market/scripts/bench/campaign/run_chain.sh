#!/usr/bin/env bash
# Sequential campaign runner: P1 (direct + netem) then P2 (Veilid core).
# Each stage runs in a subshell so exported env (esp. BENCH_OUT) cannot leak
# between stages. Detach with:
#   setsid nohup bash scripts/bench/campaign/run_chain.sh &
# Logs land next to this script's LOGDIR (override with CHAIN_LOGDIR).
set -u
CAMPAIGN="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGDIR="${CHAIN_LOGDIR:-$CAMPAIGN/../../../bench-results/logs}"
mkdir -p "$LOGDIR"

echo "=== chain start: $(date -Is) ===" >> "$LOGDIR/chain.log"

( bash "$CAMPAIGN/p1_direct_netem.sh" ) > "$LOGDIR/p1.log" 2>&1
echo "p1 done rc=$? $(date -Is)" >> "$LOGDIR/chain.log"

( bash "$CAMPAIGN/p2_core.sh" ) > "$LOGDIR/p2.log" 2>&1
echo "p2 done rc=$? $(date -Is)" >> "$LOGDIR/chain.log"

echo "=== chain end: $(date -Is) ===" >> "$LOGDIR/chain.log"
