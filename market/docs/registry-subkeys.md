# Registry subkey sharding (deferred design note)

Status: proposal, NOT merged. A prototype exists on branch `idiom/registry-shards` (`d0462ce`, see section 10). Scope: `src/veilid/registry.rs`, `src/veilid/registry_types.rs`.

## 1. Motivation

Today the master registry is one `DHTSchema::dflt(1)` record. Its owner keypair is derived deterministically from the network key (`derive_registry_keypair`), so every node can write it. The record key is `BLAKE3("VLD0" || owner_pubkey || "DFLT"+1u16le)` (now obtained from Veilid via `VeilidAPI::get_dht_record_key`, see `derive_master_registry_key`), so all nodes on a network agree on it without coordination.

Consequences:

- Every node writes subkey 0 with the same keypair. Concurrent flushes race at the same seqnum and the DHT keeps one writer's value.
- `flush_registry_to_dht` copes with this by compare-and-merge. `set_dht_value` returns the value the network kept. If that is not ours, we merge it (G-Set) and write again, up to `REGISTRY_FLUSH_MAX_ATTEMPTS` (5). Under heavy contention the loop can exhaust and the flush errors out. Entries are then only recovered on the next periodic flush (~60 s).
- Capacity: `MarketRegistry::merge` caps sellers and routes at 200 each, and the whole CBOR blob must fit one subkey (`MAX_DHT_VALUE_SIZE`, a Veilid per-subkey cap of 32 KiB). 200 routes with route blobs is close to or above that bound, so the single subkey is also a size ceiling.

## 2. Schema and subkey assignment

- Schema: `DHTSchema::dflt(64)`. Compiled form is "DFLT" + 64u16le, which changes the record key (see section 7).
- Same shared keypair as today (any node can write any subkey). No new trust model; the existing "bound seller entry beats squatter" rule in `merge` still applies at read time.
- Assignment: `subkey = u32_le(BLAKE3(node_id_bytes)[0..4]) % 64`. BLAKE3 is already a dependency. Use the raw node id bytes, not a display string, so all implementations agree. SHA-256 would work equally well; the requirement is only that the function is fixed and documented.
- Collisions: with N nodes in 64 buckets, collisions are expected (birthday bound, about 50% at 10 nodes). They are harmless for correctness. Colliding nodes share a subkey and fall back to today's compare-and-merge on that subkey only. Expected writers per subkey drops about 64x versus today.
- Function should be a pure `fn registry_subkey(node_id: &[u8]) -> u32` so it is unit-testable.

## 3. Write path

1. Use the pooled master-registry handle, open for writing with the shared keypair (as now).
2. Read only our subkey: `get_dht_value(key, subkey, true)`.
3. Build `mine` = our local entries only: our route and the seller entries this node proved (self-bound). Merge in whatever is currently in that subkey (covers colliding nodes).
4. `set_dht_value(key, subkey, cbor, None)`; if the returned value differs, merge it and retry (existing loop, unchanged logic, same 5-attempt cap).

The write no longer needs the whole registry, so it stays small. Per-node payload is one route plus a few seller entries, far below 32 KiB, even with a few colliding nodes. A defensive size check should drop oldest routes or fail loudly before `set_dht_value` rather than rely on the DHT error.

## 4. Read path

Naive reading (64 `get_dht_value` calls with `force_refresh=true`) is 64 network round trips and should be avoided.

Preferred:
1. `RoutingContext::inspect_dht_record(key, Some(ValueSubkeyRangeSet::full()), DHTReportScope::SyncGet)` returns per-subkey sequence numbers.
2. Keep a local cache `HashMap<u32, seq>`. Fetch only subkeys that are non-`None` and newer than the cached seq (`get_dht_value(.., force_refresh=true)` for those).
3. `MarketRegistry::merge` each result into `local_registry`. Merge is commutative, associative and idempotent, so order and duplicates do not matter.

Alternative: `VeilidAPI::transact_dht_records` (0.5.8; online-only, up to 32 records per transaction). Whether it batches subkey reads more cheaply than inspect-then-get is not verified; evaluate during implementation.

`fetch_registry` keeps its signature. Only its internals change.

## 5. Watch integration

One `DHTOperations::watch_dht_values(key, 0..=63)` subscription. Each `ValueChange` lists the changed subkeys (with data for the first), so the consumer fetches only those and merges, instead of refetching the whole registry. A `value: None` change (lagged subscriber, or a watch that died and was re-armed by `handle_value_change`) means re-read every watched subkey through the inspect path above.

## 6. Size limits

- Per subkey: 32 KiB hard cap. Per-node payload is expected to be a few KiB.
- The 200-entry caps in `merge` remain as a global bound on the merged in-memory view (and bound read cost). They are no longer a wire-size constraint, since total capacity becomes up to 64 x 32 KiB.
- Total record size is bounded by the schema (64 subkeys), not by a single blob.

## 7. Migration and backward safety

The record key hashes the compiled schema, so `dflt(64)` yields a different key than `dflt(1)`. Old and new nodes would compute different registry keys and partition into two disjoint registries: neither would see the other's sellers or routes.

This cannot be made safe inside the DHT layer alone. Options:

- Flag day (simplest): all nodes upgrade together. Bump a registry version in the network-key derivation (for example `derive_registry_keypair(network_key || "registry-v2")`) so old and new never share a key even by accident, and an old node on a new network fails visibly instead of silently splitting.
- Transitional dual-read / dual-write: new nodes read both the old `DFLT(1)` record and the new one, and write both. Cost: doubles registry traffic and keeps the contention problem alive during the transition; needs a removal date.

Recommendation: flag day with a versioned derivation, since this is a research deployment with a controlled node set.

## 8. Why deferred

- Not backward-safe within the DHT layer (section 7); it needs a coordinated, versioned rollout.
- Needs end-to-end validation on the devnet (multi-node route discovery, watch delivery, inspect semantics on 0.5.8). This change set could not run devnet, and unit tests cannot establish those behaviours.
- It affects coordinator and peer-discovery timing: reads change from one `get` to inspect-then-get, and writes land on per-node subkeys, so visibility latency and the 60 s flush cadence need re-measuring against auction timeouts.
- The current compare-and-merge loop already removes the silent entry loss. Remaining cost is retries under contention, which is acceptable at current network sizes.

## 9. Test plan

Unit (mock-based, no network):
- `registry_subkey` is deterministic, always < 64, and roughly uniform over random node ids.
- Different node ids with a forced collision produce the same subkey; known vectors pinned.
- Write-path logic against a mock DHT: only our subkey is written; a lost race on a colliding subkey merges and retries; exhaustion after 5 attempts returns an error.
- Read-path logic: merging N per-subkey registries yields the same result in any order (extends existing G-Set merge tests); stale seq subkeys are skipped; corrupted subkey data is ignored without discarding others.
- Size guard rejects an oversize per-node payload.
- Key derivation: `dflt(64)` key differs from `dflt(1)` key and is stable per network (mirrors `master_registry_key_comes_from_veilid_and_is_stable`).

Devnet E2E:
- Multi-node startup storm: all nodes register simultaneously; verify every route and seller is visible to all nodes within the existing discovery timeout, and measure flush retries versus the current baseline.
- Forced subkey collision between two nodes.
- Watch delivery on per-subkey changes; node restart and re-registration.
- Mixed-version run to confirm the flag-day guard (old node cannot silently join a v2 network).

## 10. Prototype result (2026-12-07)

`idiom/registry-shards` implements sections 2-5 (`dflt(64)`, versioned key
derivation, own-subkey writes, inspect-then-get reads, 64-subkey watch).
Unit tests pass. On the 40-node devnet (bench mascot N=10 x3, shamir N=6 x3)
it ran with no subkey collisions, yet one shamir trial still had one
participant unable to read one peer's subkey for 60 s, although that peer had
written it twice. The residual failure is DHT visibility latency for some
(reader, record) pairs on a fresh devnet, not the same-sequence conflict this
design removes. The conflict itself is handled on the main line (`idiom/final`) by the jittered
republish (`AuctionCoordinator::spawn_registry_settle`) and the
anti-entropy write-back in `RegistryOperations::fetch_registry`. The
prototype is therefore kept unmerged; reconsider it for capacity (section 6)
rather than for convergence.
