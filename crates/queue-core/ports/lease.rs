// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Minimum node-lease evidence consumed by distributed queue control.

use async_trait::async_trait;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueLeaseObservation {
    pub node_id: String,
    pub process_generation: String,
    pub lease_etag: String,
    pub probe_public_key: String,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueueLeaseReadError {
    #[error("queue node-lease read failed: {0}")]
    Backend(String),
}

#[async_trait]
pub trait QueueLeaseReader: Send + Sync {
    async fn read_queue_lease(
        &self,
        node_id: &str,
    ) -> Result<Option<QueueLeaseObservation>, QueueLeaseReadError>;
}
