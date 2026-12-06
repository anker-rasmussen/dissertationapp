//! Offline (never attached) Veilid API instance for unit tests.
//!
//! `api_startup` without `attach` brings up crypto, the table store and the
//! route-spec store but opens no sockets and talks to no peers, so it is safe
//! to use in the default (non-E2E) test suite.  It lets tests construct the
//! real `MpcRouteManager`, `MpcTunnelProxy`, `MpcOrchestrator` and
//! `AuctionCoordinator` types to exercise their local state machines.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use veilid_core::{
    api_startup, RouteId, VeilidAPI, VeilidConfig, VeilidConfigProtectedStore,
    VeilidConfigTableStore,
};

static INSTANCE: AtomicU32 = AtomicU32::new(0);

/// An offline [`VeilidAPI`] plus the scratch directory backing its stores.
pub struct OfflineVeilid {
    pub api: VeilidAPI,
    dir: std::path::PathBuf,
}

impl OfflineVeilid {
    /// Start a fresh, isolated, unattached Veilid instance.
    #[allow(clippy::expect_used)]
    pub async fn start() -> Self {
        let n = INSTANCE.fetch_add(1, Ordering::Relaxed);
        let namespace = format!("market-unit-{}-{n}", std::process::id());
        let dir = std::env::temp_dir().join(&namespace);
        std::fs::create_dir_all(&dir).expect("create offline veilid dir");
        let config = VeilidConfig {
            program_name: "market".into(),
            namespace,
            protected_store: VeilidConfigProtectedStore {
                always_use_insecure_storage: true,
                directory: dir.join("protected").to_string_lossy().into_owned(),
                ..Default::default()
            },
            table_store: VeilidConfigTableStore {
                directory: dir.join("table").to_string_lossy().into_owned(),
                ..Default::default()
            },
            ..Default::default()
        };
        let api = api_startup(Arc::new(|_| {}), config)
            .await
            .expect("offline veilid api startup");
        Self { api, dir }
    }

    /// Shut the instance down and remove its scratch directory.
    pub async fn shutdown(self) {
        self.api.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Deterministic fake [`RouteId`] for tests that only track route handles.
#[allow(clippy::expect_used)]
pub fn make_test_route_id(id: u8) -> RouteId {
    let mut bytes = [id; 32];
    bytes[1] = id.wrapping_add(7);
    let encoded = data_encoding::BASE64URL_NOPAD.encode(&bytes);
    RouteId::try_from(format!("VLD0:{encoded}").as_str()).expect("valid RouteId")
}
