#!/usr/bin/env bash
# P5 — multi-host validation over Tailscale: bidders run on a second machine,
# splitting CPU/RAM load and removing the single-box contention confound.
#
# Prerequisites on the REMOTE host (see market/join-tailnet.sh for details):
#   - market-headless release binary at the same path (or BENCH_REMOTE_BINARY)
#   - libveilid_ipspoof.so built (or BENCH_REMOTE_IPSPOOF)
#   - MP-SPDZ checkout with compiled schedules + P0..P19 SSL certs
#   - passwordless ssh from this machine
#
# Required env:
#   BENCH_REMOTE_HOSTS   e.g. "broadcom@100.64.0.2:41-60"  (offset range)
#   BENCH_DEVNET_HOST_IP this machine's Tailscale IPv4
set -uo pipefail
source "$(dirname "$0")/common.sh"

: "${BENCH_REMOTE_HOSTS:?set BENCH_REMOTE_HOSTS as user@host:first-last}"
: "${BENCH_DEVNET_HOST_IP:?set BENCH_DEVNET_HOST_IP to this hosts tailscale IPv4}"

export BENCH_REMOTE_HOSTS BENCH_DEVNET_HOST_IP

run_veilid mascot 40 "3 5 8 10" 10
run_veilid shamir 40 "3 5 8 10" 10
