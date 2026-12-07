//! Broadcast and registry announcement methods.

use tracing::{debug, info, warn};
use veilid_core::{RecordKey, Target};

use super::AuctionCoordinator;
use crate::config::{self, now_unix};
use crate::error::MarketResult;

use super::super::bid_announcement::AuctionMessage;
use crate::veilid::listing_ops::ListingOperations;

impl AuctionCoordinator {
    /// Broadcast our bid announcement to all known peers via AppMessage
    pub async fn broadcast_bid_announcement(
        &self,
        listing_key: &RecordKey,
        bid_record_key: &RecordKey,
    ) -> MarketResult<()> {
        info!(
            "Broadcasting bid announcement for listing {} to all peers",
            listing_key
        );

        let announcement = AuctionMessage::bid_announcement(
            listing_key.clone(),
            self.my_node_id.clone(),
            bid_record_key.clone(),
            now_unix(),
        );

        let data = announcement.to_signed_bytes(&self.signing_key)?;
        let delivered = self.broadcast_message_delivered(&data).await?;

        // Only the listing's seller writes the authoritative DHT bid registry, so
        // an announcement that reached other bidders but not the seller is lost:
        // the seller would run the auction without us while the other bidders
        // expect us as a party, stalling the route exchange.
        if self
            .bid_announcement_reached_seller(listing_key, &delivered)
            .await
        {
            debug!("Broadcast completed: sent to {} peers", delivered.len());
        } else {
            warn!(
                "Bid announcement reached {} peer(s) but not the seller, queuing for retry",
                delivered.len()
            );
            self.pending_bid_announcements.lock().await.push((
                listing_key.clone(),
                bid_record_key.clone(),
                0,
            ));
        }

        Ok(())
    }

    /// Did a bid announcement for `listing_key` reach its seller?
    ///
    /// True when we are the seller (our own bid goes straight into the registry).
    /// If the seller cannot be resolved, falls back to "reached anyone".
    async fn bid_announcement_reached_seller(
        &self,
        listing_key: &RecordKey,
        delivered: &[String],
    ) -> bool {
        let seller = {
            let owned = self.owned_listings.lock().await;
            owned.contains_key(listing_key)
        }
        .then(|| self.my_node_id.clone());
        let seller = match seller {
            Some(s) => Some(s),
            None => ListingOperations::new(self.dht.clone())
                .get_listing(listing_key)
                .await
                .ok()
                .flatten()
                .map(|l| l.seller),
        };
        match seller {
            Some(seller) if seller == self.my_node_id => true,
            Some(seller) => {
                let seller = seller.to_string();
                delivered.contains(&seller)
            }
            None => !delivered.is_empty(),
        }
    }

    /// Retry bid announcements that failed to broadcast (e.g. routes weren't ready).
    pub(super) async fn retry_pending_bid_announcements(&self) {
        let pending = {
            let mut queue = self.pending_bid_announcements.lock().await;
            if queue.is_empty() {
                return;
            }
            std::mem::take(&mut *queue)
        };

        debug!("Retrying {} pending bid announcement(s)", pending.len());

        for (listing_key, bid_record_key, retries) in pending {
            let announcement = AuctionMessage::bid_announcement(
                listing_key.clone(),
                self.my_node_id.clone(),
                bid_record_key.clone(),
                now_unix(),
            );

            match announcement.to_signed_bytes(&self.signing_key) {
                Ok(data) => match self.broadcast_message_delivered(&data).await {
                    Ok(delivered)
                        if self
                            .bid_announcement_reached_seller(&listing_key, &delivered)
                            .await =>
                    {
                        info!(
                            "Retry succeeded: bid announcement for {} sent to {} peers including the seller",
                            listing_key,
                            delivered.len()
                        );
                    }
                    Ok(_) => {
                        if retries < config::MAX_BID_ANNOUNCE_RETRIES {
                            warn!(
                                "Retry failed: seller still unreachable, re-queuing bid announcement (attempt {})",
                                retries + 1
                            );
                            self.pending_bid_announcements.lock().await.push((
                                listing_key,
                                bid_record_key,
                                retries + 1,
                            ));
                        } else {
                            warn!(
                                "Dropping bid announcement for {} after {} retries",
                                listing_key,
                                retries + 1
                            );
                        }
                    }
                    Err(e) => {
                        if retries < config::MAX_BID_ANNOUNCE_RETRIES {
                            warn!("Retry error for bid announcement: {}", e);
                            self.pending_bid_announcements.lock().await.push((
                                listing_key,
                                bid_record_key,
                                retries + 1,
                            ));
                        } else {
                            warn!(
                                "Dropping bid announcement for {} after {} retries: {}",
                                listing_key,
                                retries + 1,
                                e
                            );
                        }
                    }
                },
                Err(e) => {
                    warn!("Failed to serialize bid announcement for retry: {}", e);
                }
            }
        }
    }

    /// Broadcast a message to all known peers via private routes stored in the
    /// master registry.  Uses `app_call` for confirmed delivery because `app_message`
    /// is fire-and-forget and silently drops data on stale routes.
    async fn broadcast_message(&self, data: &[u8]) -> MarketResult<usize> {
        Ok(self.broadcast_message_delivered(data).await?.len())
    }

    /// Like [`Self::broadcast_message`], returning the node ids it reached.
    async fn broadcast_message_delivered(&self, data: &[u8]) -> MarketResult<Vec<String>> {
        let route_blobs = {
            let mut ops = self.registry_ops.lock().await;
            ops.fetch_route_blobs(&self.my_node_id.to_string()).await?
        };

        if route_blobs.is_empty() {
            warn!("No peer route blobs in registry, nothing to broadcast");
            return Ok(Vec::new());
        }

        let routing_context = self.api.routing_context()?;

        let mut delivered = Vec::new();
        for (node_id, blob) in &route_blobs {
            match self.api.import_remote_private_route(blob.clone()) {
                Ok(route_id) => {
                    match routing_context
                        .app_call(Target::RouteId(route_id.clone()), data.to_vec())
                        .await
                    {
                        Ok(_) => {
                            delivered.push(node_id.clone());
                        }
                        Err(e) => {
                            debug!("Failed to send to node {} via route: {}", node_id, e);
                        }
                    }
                    let _ = self.api.release_private_route(route_id);
                }
                Err(e) => {
                    debug!("Failed to import route for node {}: {}", node_id, e);
                }
            }
        }

        if delivered.is_empty() {
            warn!("Broadcast failed for all {} route blobs", route_blobs.len());
        }

        Ok(delivered)
    }

    /// Broadcast a `SellerRegistration` to all peers.
    pub async fn broadcast_seller_registration(&self, catalog_key: &RecordKey) -> MarketResult<()> {
        info!(
            "Broadcasting SellerRegistration with catalog {}",
            catalog_key
        );
        let msg = AuctionMessage::seller_registration(
            self.my_node_id.clone(),
            catalog_key.clone(),
            now_unix(),
        );
        let data = msg.to_signed_bytes(&self.signing_key)?;
        let sent = self.broadcast_message(&data).await?;
        debug!("Sent SellerRegistration to {} peers", sent);
        Ok(())
    }

    /// Broadcast the master registry DHT key to all peers.
    ///
    /// If the registry key is not yet known, this is a no-op.
    pub async fn broadcast_registry_announcement(&self) -> MarketResult<()> {
        let key = {
            let ops = self.registry_ops.lock().await;
            ops.master_registry_key()
        };
        let Some(registry_key) = key else {
            debug!("No master registry key to broadcast");
            return Ok(());
        };
        info!(
            "Broadcasting RegistryAnnouncement with key {}",
            registry_key
        );
        let msg = AuctionMessage::registry_announcement(registry_key, now_unix());
        let data = msg.to_signed_bytes(&self.signing_key)?;
        let sent = self.broadcast_message(&data).await?;
        debug!("Sent RegistryAnnouncement to {} peers", sent);
        Ok(())
    }
}
