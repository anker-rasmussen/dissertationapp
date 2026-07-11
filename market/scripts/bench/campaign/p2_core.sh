#!/usr/bin/env bash
# P2 — Veilid core matrix: 40-node devnet, hop=1, cold restarts, n=20.
# The headline dataset. Resumable; expect overnight runtime.
set -uo pipefail
source "$(dirname "$0")/common.sh"

run_veilid mascot 40 "3 4 5 6 8 10" 20
run_veilid shamir 40 "3 4 6 8 10 15 20" 20
