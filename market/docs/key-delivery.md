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
  stores the key. `AuctionCoordinator::recover_sealed_key` polls the subkey a
  bounded number of times (10 x 3 s) when the app_call never arrived.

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
- Recovery is pull-based and bounded. Nothing calls `recover_sealed_key`
  automatically yet; the follow-up is to call it from the monitor or replace it
  with `watch_dht_values` on subkey 2.
- Listings created by older builds have only 2 subkeys. Their durable write
  fails (logged) and only the fast path remains.
