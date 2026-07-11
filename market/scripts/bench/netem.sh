#!/usr/bin/env bash
# netem.sh — Network-emulation baseline sweep for run_mpc_direct.sh.
#
# Applies a `netem` one-way delay to the loopback interface (`lo`) via `tc`,
# then runs run_mpc_direct.sh once per configured delay so its CSV rows are
# labelled with the corresponding `netem_delay_ms` (see that script's
# `NETEM_DELAY_MS` env var — it records whatever value it's given but does
# not configure `tc` itself; this script is what actually applies it).
#
# IMPORTANT — loopback is traversed twice per round trip: a `netem delay`
# qdisc on `dev lo root` only shapes egress traffic, but on loopback every
# packet's egress *is* the peer's ingress on the same interface. A request
# and its reply therefore each cross the delayed egress path once, so the
# effective round-trip time is approximately 2x the configured one-way delay
# (e.g. NETEM_DELAYS_MS=18 → ~36ms RTT as seen by the MPC parties).
#
# Usage:
#   sudo -v   # cache a sudo timestamp (or configure passwordless `tc`, see below)
#   bash scripts/bench/netem.sh
#
# Environment variables:
#   NETEM_DELAYS_MS  — space-separated one-way delays in ms to sweep, in order
#                      (default: "0 9 18 36"). A value of 0 removes the qdisc
#                      instead of applying a zero-delay one.
#
#   Pass-through variables forwarded as-is to run_mpc_direct.sh (see that
#   script's own header for what each controls); leave unset to use its
#   defaults:
#   BENCH_PROTOCOLS, BENCH_PARTIES, BENCH_ITERS, MP_SPDZ_DIR, BENCH_OUT
#
# Requirements:
#   This script shells out to `sudo tc`, so it needs either passwordless sudo
#   for `tc` (see visudo example in the error message below) or a sudo
#   timestamp cached beforehand via `sudo -v`. It fails fast with a clear
#   message if neither is available.

set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
NETEM_DELAYS_MS="${NETEM_DELAYS_MS:-0 9 18 36}"
NETEM_IFACE="lo"

# Pass-through variables understood by run_mpc_direct.sh — forwarded as-is.
# Left unset (empty), that script's own `${VAR:-default}` fallbacks apply.
: "${BENCH_PROTOCOLS:=}"
: "${BENCH_PARTIES:=}"
: "${BENCH_ITERS:=}"
: "${MP_SPDZ_DIR:=}"
: "${BENCH_OUT:=}"
export BENCH_PROTOCOLS BENCH_PARTIES BENCH_ITERS MP_SPDZ_DIR BENCH_OUT

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_MPC_DIRECT="${SCRIPT_DIR}/run_mpc_direct.sh"

if [[ ! -x "$RUN_MPC_DIRECT" && ! -f "$RUN_MPC_DIRECT" ]]; then
    echo "ERROR: run_mpc_direct.sh not found next to netem.sh at: $RUN_MPC_DIRECT" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

log_progress() { echo "[$(date '+%H:%M:%S')] $*" >&2; }
log_warn()     { echo "WARNING: $*" >&2; }

# remove_qdisc — best-effort: succeeds whether or not a qdisc is present.
remove_qdisc() {
    sudo -n tc qdisc del dev "$NETEM_IFACE" root >/dev/null 2>&1 || true
}

# ---------------------------------------------------------------------------
# Sanity-check sudo access to `tc` before doing anything else.
# ---------------------------------------------------------------------------
if ! sudo -n tc qdisc show dev "$NETEM_IFACE" >/dev/null 2>&1; then
    cat >&2 <<EOF
ERROR: 'sudo -n tc qdisc show dev ${NETEM_IFACE}' failed.

This script needs passwordless sudo access to 'tc' (netem runs need root),
or a sudo timestamp cached from a recent interactive 'sudo' call. Either:

  1. Run 'sudo -v' first in this shell to cache a timestamp, then re-run this
     script within its lifetime (usually a few minutes); or
  2. Grant passwordless sudo for tc via visudo, e.g.:
       $(whoami) ALL=(ALL) NOPASSWD: /usr/sbin/tc, /sbin/tc
EOF
    exit 1
fi

# Always leave the interface clean on exit, success or failure.
trap remove_qdisc EXIT

# ---------------------------------------------------------------------------
# Main sweep
# ---------------------------------------------------------------------------
log_progress "netem sweep: delays_ms=[${NETEM_DELAYS_MS}] iface=${NETEM_IFACE}"

for delay_ms in $NETEM_DELAYS_MS; do
    if [[ "$delay_ms" -gt 0 ]]; then
        log_progress "Applying netem delay: ${delay_ms}ms one-way on ${NETEM_IFACE} (~$((delay_ms * 2))ms RTT)"
        sudo tc qdisc replace dev "$NETEM_IFACE" root netem delay "${delay_ms}ms"
    else
        log_progress "Clearing netem delay on ${NETEM_IFACE} (baseline, 0ms)"
        remove_qdisc
    fi

    export NETEM_DELAY_MS="$delay_ms"
    log_progress "Running run_mpc_direct.sh with NETEM_DELAY_MS=${delay_ms}..."
    bash "$RUN_MPC_DIRECT"

    log_progress "Done with delay=${delay_ms}ms"
done

log_progress "netem sweep complete."
