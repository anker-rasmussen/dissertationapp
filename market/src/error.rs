/// Domain-specific error types for the marketplace library.
#[derive(Debug, thiserror::Error)]
pub enum MarketError {
    #[error("DHT operation failed: {0}")]
    Dht(String),

    #[error("Serialization failed: {0}")]
    Serialization(String),

    #[error("Cryptographic operation failed: {0}")]
    Crypto(String),

    #[error("MPC execution failed: {0}")]
    Mpc(String),

    #[error("Network operation failed: {0}")]
    Network(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Invalid state: {0}")]
    InvalidState(String),

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Process execution failed: {0}")]
    Process(String),

    #[error("Validation failed: {0}")]
    Validation(String),

    #[error("Operation timed out: {0}")]
    Timeout(String),

    /// A Veilid API failure, preserved so callers can classify it.
    #[error(transparent)]
    Veilid(#[from] veilid_core::VeilidAPIError),
}

impl MarketError {
    /// Whether retrying the same operation unchanged may succeed.
    ///
    /// True for Veilid `TryAgain`, `Timeout` and `NoConnection`, and for
    /// [`MarketError::Timeout`].
    pub const fn is_transient(&self) -> bool {
        use veilid_core::VeilidAPIError as E;
        matches!(
            self,
            Self::Timeout(_)
                | Self::Veilid(E::TryAgain { .. } | E::Timeout | E::NoConnection { .. })
        )
    }

    /// Whether the target route is no longer valid and must be re-imported
    /// (Veilid `InvalidTarget`).
    pub const fn is_route_invalid(&self) -> bool {
        matches!(
            self,
            Self::Veilid(veilid_core::VeilidAPIError::InvalidTarget { .. })
        )
    }
}

impl From<bincode::Error> for MarketError {
    fn from(e: bincode::Error) -> Self {
        Self::Serialization(format!("Bincode error: {e}"))
    }
}

impl From<std::io::Error> for MarketError {
    fn from(e: std::io::Error) -> Self {
        Self::Network(format!("IO error: {e}"))
    }
}

/// Convenience type alias.
pub type MarketResult<T> = Result<T, MarketError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_display_dht_error() {
        let err = MarketError::Dht("Failed to write record".to_string());
        let display = format!("{err}");
        assert_eq!(display, "DHT operation failed: Failed to write record");
    }

    #[test]
    fn test_display_validation_error() {
        let err = MarketError::Validation("Invalid bid amount".to_string());
        let display = format!("{err}");
        assert_eq!(display, "Validation failed: Invalid bid amount");
    }

    fn veilid(e: veilid_core::VeilidAPIError) -> MarketError {
        e.into()
    }

    #[test]
    fn transient_classification() {
        use veilid_core::VeilidAPIError as E;
        assert!(veilid(E::try_again("busy")).is_transient());
        assert!(veilid(E::Timeout).is_transient());
        assert!(veilid(E::no_connection("down")).is_transient());
        assert!(MarketError::Timeout("slow".into()).is_transient());
        assert!(!veilid(E::invalid_target("gone")).is_transient());
        assert!(!veilid(E::Shutdown).is_transient());
        assert!(!MarketError::Network("x".into()).is_transient());
    }

    #[test]
    fn route_invalid_classification() {
        use veilid_core::VeilidAPIError as E;
        assert!(veilid(E::invalid_target("gone")).is_route_invalid());
        assert!(!veilid(E::try_again("busy")).is_route_invalid());
        assert!(!veilid(E::Timeout).is_route_invalid());
        assert!(!MarketError::Network("x".into()).is_route_invalid());
    }

    #[test]
    fn veilid_error_is_preserved_and_displayed_transparently() {
        let err = veilid(veilid_core::VeilidAPIError::Shutdown);
        assert!(matches!(
            err,
            MarketError::Veilid(veilid_core::VeilidAPIError::Shutdown)
        ));
        assert_eq!(err.to_string(), "Shutdown");
    }

    #[test]
    fn test_from_bincode_error() {
        // Create a bincode error by attempting to deserialize invalid data
        let invalid_data = vec![0xFF, 0xFF, 0xFF];
        let bincode_err = bincode::deserialize::<u64>(&invalid_data).unwrap_err();

        // Convert to MarketError
        let market_err: MarketError = bincode_err.into();

        // Verify it's a Serialization error
        match market_err {
            MarketError::Serialization(msg) => {
                assert!(msg.contains("Bincode error:"));
            }
            _ => panic!("Expected Serialization variant"),
        }
    }
}
