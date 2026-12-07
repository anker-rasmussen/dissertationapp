# Content-key delivery via HPKE

## Before
After the MPC the seller challenges the winner (`WinnerDecryptionRequest`),
checks the reveal (`WinnerBidReveal`) against the MPC-input commitment
snapshot, then sent the AES content key **in plaintext** inside a signed
`DecryptionHashTransfer` app_call over the winner's private route. Delivery
needed a live route and an online winner at that moment. Confidentiality rested
only on Veilid's route encryption; anything that logged or mis-routed the
payload (a relay bug, our own debug logging, a wrongly imported route) exposed
the key.

## Now (`src/veilid/key_delivery.rs`)
- Verification is unchanged. On success the seller seals the key with the VLD0
  crypto system: `encapsulation_key_from_signing_key(winner)` + `hpke_seal`.
  The node identity *is* the Ed25519 signing key (`identity-binding.md`), so no
  extra key exchange is needed.
- AAD = `len||listing key || len||winner pubkey || "market/key-delivery/v1"`.
  A blob only opens for that listing, that recipient and this protocol.
- The same signed `DecryptionHashTransfer` (with the sealed blob in the
  `decryption_hash` field, hex-encoded) is sent two ways at once:
  1. fast path: an app_call over the winner's MPC route, as before;
  2. durable path: written to the seller-owned listing subkey
     `subkeys::SEALED_CONTENT_KEY` (2). `DHT_SUBKEY_COUNT` went from 2 to 3.
- Winner: either path leads to `accept_sealed_key`. That checks the seller
  signature (signer == `listing.seller` identity), opens the blob with its own
  signing secret (`decapsulation_key_from_signing_secret` + `hpke_open`) and
  stores the key.

## Recovery (watch-driven)
- When the MPC says we won (`MpcOrchestrator::is_expected_winner`), the
  monitor (after `handle_auction_end` succeeds) and the challenge handler call
  `AuctionCoordinator::spawn_sealed_key_recovery`. At most one recovery task
  runs per listing (`key_recoveries`), detached, and it stops on shutdown.
- The task subscribes first (`ChangeWaker` on a DHT watch of subkey
  `SEALED_CONTENT_KEY`), so a publish during the grace period is not missed.
  It then waits `KEY_RECOVERY_GRACE` (5 s) for the app_call fast path.
- After that it reads the subkey whenever the watch fires, with a safety-net
  re-read every `KEY_RECOVERY_FALLBACK_POLL` (10 s) in case a notification
  is lost or the watch expires. It stops as soon as the key is held, by
  either path, or after `KEY_RECOVERY_TIMEOUT` (2 min). Each stored value goes
  through the same seller-signature check as the app_call
  (`accept_stored_transfer`).
- `recover_sealed_key` is the on-demand form (no grace; 10 x 3 s bound, also
  watch-woken) for callers that need the key now.

## Wire format
Breaking. `DecryptionHashTransfer.decryption_hash` now carries the hex of the
HPKE blob, not the key hex, and listing records have 3 subkeys. Old and new
nodes cannot complete an auction together.

## Residual risks
- HPKE base mode does not authenticate the sender. Authenticity comes from the
  seller's Ed25519 envelope signature, which is checked on both paths.
- The sealed blob is public on the DHT. Its secrecy now depends on the winner's
  identity key staying secret (forward secrecy holds only for the ephemeral KEM
  half). A later compromise of the winner's identity key reveals the content key.
- Key reuse: the identity key signs, routes and now also decapsulates. Veilid
  derives the X25519 key from it, and the AAD label separates the uses.
- A malicious seller can still seal a wrong key. That is outside this threat
  model, as before.
- Recovery is bounded (2 min after the grace period). A seller that publishes
  later than that, or a winner that restarts (its identity is per process
  run, see `identity-binding.md`), does not get the key automatically.
- Listings created by older builds have only 2 subkeys. Their durable write
  fails (logged) and only the fast path remains.
