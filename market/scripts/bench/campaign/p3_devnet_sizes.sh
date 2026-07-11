#!/usr/bin/env bash
# P3 — devnet-size axis: repeat the core matrix on 60- and 80-node devnets.
set -uo pipefail
source "$(dirname "$0")/common.sh"

run_veilid mascot "60 80" "3 4 5 6 8 10" 20
run_veilid shamir "60 80" "3 4 6 8 10 15 20" 20
