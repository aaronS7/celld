// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! JetStream KV adapter for the backend-neutral queue lifecycle repository.

use async_nats::jetstream;
use async_trait::async_trait;
use bytes::Bytes;
use celld_queue_core::lifecycle::{self, QueueLifecycleStore};
use celld_queue_core::model::{QueuePlannedResource, QueueResourcePlan};
use std::fmt;

pub(crate) struct NatsQueueLifecycleStore<'a> {
    store: &'a jetstream::kv::Store,
}

impl<'a> NatsQueueLifecycleStore<'a> {
    pub fn new(store: &'a jetstream::kv::Store) -> Self {
        Self { store }
    }

    async fn classify_write_error(
        &self,
        key: &str,
        expected_revision: Option<u64>,
        error: impl fmt::Display,
    ) -> lifecycle::QueueLifecycleStoreError {
        match self.store.entry(key).await {
            Ok(Some(entry))
                if expected_revision.is_none()
                    || expected_revision.is_some_and(|expected| entry.revision != expected) =>
            {
                lifecycle::QueueLifecycleStoreError::Conflict
            }
            Ok(None) if expected_revision.is_some() => {
                lifecycle::QueueLifecycleStoreError::Conflict
            }
            _ => lifecycle::QueueLifecycleStoreError::Backend(error.to_string()),
        }
    }
}

#[async_trait]
impl QueueLifecycleStore for NatsQueueLifecycleStore<'_> {
    async fn load(
        &self,
        key: &str,
    ) -> Result<Option<lifecycle::StoredLifecycleValue>, lifecycle::QueueLifecycleStoreError> {
        let entry = self
            .store
            .entry(key)
            .await
            .map_err(|error| lifecycle::QueueLifecycleStoreError::Backend(error.to_string()))?;
        match entry {
            Some(entry) if entry.operation == jetstream::kv::Operation::Put => {
                Ok(Some(lifecycle::StoredLifecycleValue {
                    revision: entry.revision,
                    bytes: entry.value.to_vec(),
                }))
            }
            Some(_) => Err(lifecycle::QueueLifecycleStoreError::Backend(format!(
                "lifecycle key {key} is deleted or purged"
            ))),
            None => Ok(None),
        }
    }

    async fn create(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> Result<u64, lifecycle::QueueLifecycleStoreError> {
        match self.store.create(key, Bytes::from(bytes)).await {
            Ok(revision) => Ok(revision),
            Err(error) => Err(self.classify_write_error(key, None, error).await),
        }
    }

    async fn update(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected_revision: u64,
    ) -> Result<u64, lifecycle::QueueLifecycleStoreError> {
        match self
            .store
            .update(key, Bytes::from(bytes), expected_revision)
            .await
        {
            Ok(revision) => Ok(revision),
            Err(error) => Err(self
                .classify_write_error(key, Some(expected_revision), error)
                .await),
        }
    }
}

pub(crate) async fn load_lifecycle_record(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> Result<Option<(u64, lifecycle::QueueLifecycleRead)>, lifecycle::QueueLifecycleStoreError> {
    let key = lifecycle::lifecycle_key(&resource.primary.name);
    let Some(stored) = NatsQueueLifecycleStore::new(store).load(&key).await? else {
        return Ok(None);
    };
    Ok(Some((
        stored.revision,
        lifecycle::decode_record(
            &stored.bytes,
            lifecycle::QueueLifecycleValidationContext {
                namespace_digest: &plan.namespace_digest,
                logical_queue: &resource.logical_queue,
                physical_queue: &resource.primary.name,
            },
        ),
    )))
}

pub(crate) async fn cas_lifecycle_successor(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    guard: lifecycle::QueueLifecycleCasGuard<'_>,
    successor: &lifecycle::QueueLifecycleRecord,
) -> Result<u64, lifecycle::QueueLifecycleCasError> {
    let repository = NatsQueueLifecycleStore::new(store);
    lifecycle::compare_and_set_lifecycle_successor(&repository, plan, resource, guard, successor)
        .await
}
