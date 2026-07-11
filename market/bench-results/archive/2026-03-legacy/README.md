# Legacy benchmark data (March 2026) — NOT the dissertation dataset

These CSVs are late-March 2026 re-runs and **do not reproduce the dissertation figures**.
The `.dat` files committed under `Dissertation/Figures/data/` were generated from an earlier
dataset (10 trials per Veilid configuration) that was overwritten by these runs before being
committed anywhere.

Known mismatches against the dissertation dataset:

- Veilid configs here have 5 iterations per cell (the figures used 10).
- `direct_mpc.csv` here was recorded on a different (slower) machine: e.g. MASCOT N=10
  wall-clock median is ~11.3 s here vs ~5.97 s in `direct_mascot.dat`.
- Success rates differ (e.g. Shamir 40-node N=10: 100% here vs 70% in the figures).
- Rows have no machine/commit/config metadata, so provenance cannot be recovered.

Kept for the historical record only. Do not feed these into the preprocessing pipeline.
New canonical data lives in `bench-results/` (CSV v2 schema, with metadata columns) and is
version-controlled.
