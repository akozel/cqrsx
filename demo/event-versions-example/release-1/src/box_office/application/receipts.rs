//! The port to the receipt service. A stand-in that logs lies in `infrastructure`; the tests use
//! doubles of their own.
use async_trait::async_trait;

/// The receipt of a booking, for the fan who made it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub concert: String,
    pub seat: String,
    pub fan: String,
    /// The price paid, in whole euros.
    pub price: u32,
}

/// The receipt service, called from a task handler.
#[async_trait]
pub trait ReceiptService: Send + Sync {
    async fn send(&self, receipt: Receipt);
}

/// The task handler's dependency: the receipt service, by this type (a module provides an
/// `Arc<Receipts>`).
pub type Receipts = dyn ReceiptService;
