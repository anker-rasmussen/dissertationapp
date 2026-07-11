#!/usr/bin/env bash
# Shared environment for benchmark campaign stages.
# Source from a stage script: `source "$(dirname "$0")/common.sh"`
#
# Stage scripts are the reproducibility record for the publication dataset:
# run them in order (p0 → p5) on a single machine per dataset. All stages
# are resumable — completed (devnet,parties,iteration) cells are skipped.

CAMPAIGN_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MARKET_DIR="$(cd "$CAMPAIGN_DIR/../../.." && pwd)"
REPOS_DIR="$(cd "$MARKET_DIR/../.." && pwd)"

export MP_SPDZ_DIR="${MP_SPDZ_DIR:-$REPOS_DIR/MP-SPDZ}"
export LD_PRELOAD="${LD_PRELOAD:-$REPOS_DIR/veilid/target/release/libveilid_ipspoof.so}"

# Bidding window: bids are placed concurrently and land within ~1-3 s; the
# window is excluded from total_secs, so it only costs wall-clock time.
export BENCH_AUCTION_DURATION="${BENCH_AUCTION_DURATION:-10}"

BENCH_BIN="$MARKET_DIR/target/release/bench-auction"
VEILID_OUT="$MARKET_DIR/bench-results/veilid_auction.csv"
DIRECT_OUT="$MARKET_DIR/bench-results/direct_mpc.csv"

if [[ ! -x "$BENCH_BIN" ]]; then
    echo "ERROR: $BENCH_BIN not built. Run: cargo build --release" >&2
    exit 1
fi

run_veilid() {
    # run_veilid <protocol> <devnet_sizes> <parties> <iters> [extra env...]
    local protocol="$1" devnets="$2" parties="$3" iters="$4"
    shift 4
    echo "=== veilid: $protocol devnets=[$devnets] N=[$parties] iters=$iters $* ==="
    env \
        BENCH_MPC_PROTOCOL="$protocol" \
        BENCH_DEVNET_SIZES="$devnets" \
        BENCH_PARTIES="$parties" \
        BENCH_ITERS="$iters" \
        BENCH_OUT="${BENCH_OUT:-$VEILID_OUT}" \
        "$@" \
        "$BENCH_BIN"
}
