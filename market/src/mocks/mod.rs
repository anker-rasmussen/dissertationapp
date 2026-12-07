//! Mock implementations for testing.
//!
//! This module provides mock implementations of the trait abstractions
//! that allow unit testing without external dependencies.

pub mod dht;
pub mod process;
pub mod random;
pub mod route_store;
pub mod time;
pub mod veilid_api;

pub use dht::{
    make_test_public_key, make_test_record_key, MockDht, MockDhtFailure, SharedDhtHandle,
    SharedMockDht,
};
pub use process::SharedBidRegistry;
pub use random::MockRandom;
pub use route_store::MockRouteStore;
pub use time::MockTime;
pub use veilid_api::{make_test_route_id, OfflineVeilid};
