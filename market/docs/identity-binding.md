# Identity binding (audit F1)

## Threat
Market identities (`Listing.seller`, `BidRecord.bidder`, `party_pubkey`,
`SellerRegistration.seller_pubkey`) are Veilid node IDs, but every message is
authenticated by a separate Ed25519 key in `SignedEnvelope.signer`. Nothing
tied the two together:
- (a) a `SellerRegistration` stored *any* claimed seller pubkey under the
  sender's key, first registration wins. An attacker pre-registering a victim
  seller could forge `DecryptionHashTransfer`; the winner stored a bogus key,
  cleared its state and then rejected the genuine seller's challenge.
- (b) `BidRecord.bidder` is free-form. A forged record naming a victim,
  announced first, took the victim's MPC party slot (registries dedup by bidder).

## Options considered
1. Identity key signs `(identity, signing_key, context)`: needs the node secret
   (Veilid never exposes it) plus new signature fields.
2. DHT record owner == claimed identity: also needs the node secret. Records
   created with a fixed owner get a key derived from owner + schema, so one
   identity could hold only one bid record. Rejected.
3. **Make the signing key *be* the identity (chosen).** For VLD0 a node ID is
   the node's raw 32-byte Ed25519 public key (`RoutingTable::generate_node_id`).

## Mechanism
- `VeilidNode` generates an Ed25519 keypair and injects it as the VLD0 node
  identity (`routing_table.public_keys/secret_keys`). `AuctionCoordinator::new`
  receives the same key (`node.identity_signing_key()`), so node ID == signer.
- Checks: `SellerRegistration` needs signer == seller_pubkey. The seller's key
  for a listing is `listing.seller` itself, with no registry or bid-record
  lookup. Bid announcements need signer == bidder == `BidRecord.signing_pubkey`.
  `fetch_bid_index` and `discover_bids_from_storage` drop BidRecords not bound
  to their bidder.
- MPC signals (`MpcRouteAnnouncement`, `MpcReady`, `WinnerBidReveal`) need
  signer == the named party (`signer_is_identity`), again with no lookup.
  Membership is a separate check against the session's MPC-input BidIndex
  (`MpcRouteManager::is_party`): signals from parties outside it are ignored.
  The reveal is also checked against the committed bid. (Before, the signer was
  looked up through the DHT bid registry or local announcements, a network read
  per message that rejected genuine signals whenever the bidder's announcement
  had not been processed yet: "signer binding not found".)
- Squatting: conflicts are settled by proof, not by who came first.
  `register_seller` (only ever called with proven entries) replaces a
  conflicting entry. `MarketRegistry::merge` lets a bound entry replace an
  unbound one, and `get_seller_signing_pubkey` ignores unbound entries.

## Why
It uses Veilid's own identity guarantee: only the holder of the node secret
can sign as that node ID. Nothing has to be looked up, and no attacker-writable
registry or DHT record is trusted. It needs no new fields and no new
round-trips. **Wire format:** unchanged in layout. The meaning changes: peers
now require signer == identity, so nodes on the old (random-key) build are
rejected and every node must upgrade together (fine for the devnet).

## Residual risks
- Key reuse: the node's routing key also signs market payloads. These are
  bincode messages with small enum tags, unlike Veilid's envelope formats, but
  there is no explicit domain-separation prefix.
- The identity is per process run (as the old signing key was). After a
  restart, a node cannot finish auctions it joined before.
- The master registry is a shared-keypair record that anyone can write. Entries
  carry no signature, so a forged "bound-looking" entry (victim pubkey + victim
  key + attacker catalog) or a deletion still affects *discovery*. It no longer
  affects which key authenticates a seller.
- `Listing.seller` is still self-declared. A fake listing naming a victim
  cannot be completed, because the attacker cannot sign as the seller, but it
  can mislead browsers. A malicious seller still controls its own listing's
  bid registry and can censor bidders.
- Needs an E2E run (`--ignored`) to confirm injected node keys work on devnet.
