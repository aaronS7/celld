// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Queue lease reads backed by celld's S3 ownership store.

use crate::ownership_store::BucketOwnership;
use async_trait::async_trait;
use celld_queue_core::ports::lease::{
    QueueLeaseObservation, QueueLeaseReadError, QueueLeaseReader,
};
use std::sync::Arc;

pub(crate) struct OwnershipQueueLeaseReader {
    store: Arc<BucketOwnership>,
}

impl OwnershipQueueLeaseReader {
    pub(crate) fn new(store: Arc<BucketOwnership>) -> Self {
        Self { store }
    }
}

#[async_trait]
impl QueueLeaseReader for OwnershipQueueLeaseReader {
    async fn read_queue_lease(
        &self,
        node_id: &str,
    ) -> Result<Option<QueueLeaseObservation>, QueueLeaseReadError> {
        self.store
            .read_queue_node_lease(node_id)
            .await
            .map(|lease| {
                lease.map(|lease| QueueLeaseObservation {
                    node_id: lease.node,
                    process_generation: lease.generation,
                    lease_etag: lease.etag,
                    probe_public_key: lease.probe_public_key,
                    expires_at_ms: lease.expires_ms,
                })
            })
            .map_err(|error| QueueLeaseReadError::Backend(error.to_string()))
    }
}
