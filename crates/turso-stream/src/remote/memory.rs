use std::{collections::BTreeMap, ops::Range, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;

use crate::format::ObjectKey;

use super::{
    checked_range, key_is_within_prefix, ObjectVersion, PutPayload, RemoteError, RemoteObject,
    RemoteObjectMetadata, RemoteStore, RemoteStoreMaintenance, Result,
};

#[derive(Debug, Clone)]
struct Entry {
    body: Bytes,
    version: ObjectVersion,
}

#[derive(Debug, Default)]
struct State {
    objects: BTreeMap<ObjectKey, Entry>,
    next_version: u64,
}

impl State {
    fn issue_version(&mut self) -> Result<ObjectVersion> {
        self.next_version = self
            .next_version
            .checked_add(1)
            .ok_or(RemoteError::Internal {
                reason: "memory version counter overflowed",
            })?;
        Ok(ObjectVersion::from_parts(
            Some(format!("\"{:016x}\"", self.next_version)),
            Some(self.next_version.to_string()),
        ))
    }
}

/// A deterministic, lock-linearized backend for tests and local tooling.
#[derive(Debug, Clone, Default)]
pub struct MemoryRemoteStore {
    state: Arc<std::sync::RwLock<State>>,
}

impl MemoryRemoteStore {
    /// Creates an empty in-memory store.
    pub fn new() -> Self {
        Self::default()
    }

    fn read_state(&self) -> Result<std::sync::RwLockReadGuard<'_, State>> {
        self.state.read().map_err(|_| RemoteError::Internal {
            reason: "memory store read lock was poisoned",
        })
    }

    fn write_state(&self) -> Result<std::sync::RwLockWriteGuard<'_, State>> {
        self.state.write().map_err(|_| RemoteError::Internal {
            reason: "memory store write lock was poisoned",
        })
    }
}

#[async_trait]
impl RemoteStore for MemoryRemoteStore {
    async fn get(&self, key: &ObjectKey) -> Result<RemoteObject> {
        let state = self.read_state()?;
        let entry = state
            .objects
            .get(key)
            .ok_or_else(|| RemoteError::NotFound { key: key.clone() })?;
        Ok(RemoteObject::from_parts(
            entry.body.clone(),
            entry.version.clone(),
        ))
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let checked = checked_range(&range)?;
        let state = self.read_state()?;
        let entry = state
            .objects
            .get(key)
            .ok_or_else(|| RemoteError::NotFound { key: key.clone() })?;
        if checked.end > entry.body.len() {
            return Err(RemoteError::RangeOutOfBounds {
                key: key.clone(),
                start: range.start,
                end: range.end,
                size: entry.body.len() as u64,
            });
        }
        Ok(entry.body.slice(checked))
    }

    async fn create(&self, key: &ObjectKey, body: PutPayload) -> Result<ObjectVersion> {
        let body = Bytes::from(body);
        let mut state = self.write_state()?;
        if let Some(current) = state.objects.get(key) {
            return if current.body == body {
                Ok(current.version.clone())
            } else {
                Err(RemoteError::CreateConflict { key: key.clone() })
            };
        }

        let version = state.issue_version()?;
        state.objects.insert(
            key.clone(),
            Entry {
                body,
                version: version.clone(),
            },
        );
        Ok(version)
    }

    async fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: &ObjectVersion,
        body: PutPayload,
    ) -> Result<ObjectVersion> {
        if !expected.is_usable() {
            return Err(RemoteError::MissingVersionToken { key: key.clone() });
        }
        let body = Bytes::from(body);
        let mut state = self.write_state()?;
        let Some(current) = state.objects.get(key) else {
            return Err(RemoteError::CasConflict { key: key.clone() });
        };
        if current.version != *expected {
            return Err(RemoteError::CasConflict { key: key.clone() });
        }

        let version = state.issue_version()?;
        state.objects.insert(
            key.clone(),
            Entry {
                body,
                version: version.clone(),
            },
        );
        Ok(version)
    }
}

#[async_trait]
impl RemoteStoreMaintenance for MemoryRemoteStore {
    async fn list(&self, prefix: &ObjectKey) -> Result<Vec<RemoteObjectMetadata>> {
        let state = self.read_state()?;
        let mut objects = Vec::new();
        for (key, entry) in &state.objects {
            if key_is_within_prefix(key, prefix) {
                objects.push(RemoteObjectMetadata::from_parts(
                    key.clone(),
                    entry.body.len() as u64,
                    entry.version.clone(),
                ));
            }
        }
        Ok(objects)
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.write_state()?.objects.remove(key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::remote::conformance::run_remote_store_conformance;

    use super::*;

    #[tokio::test]
    async fn remote_memory_passes_conformance() {
        let store = MemoryRemoteStore::new();
        let key = ObjectKey::parse("probes/remote-memory").unwrap();
        run_remote_store_conformance(&store, &key).await.unwrap();
    }

    #[tokio::test]
    async fn remote_memory_maintenance_is_separate_and_prefix_scoped() {
        let store = MemoryRemoteStore::new();
        let first = ObjectKey::parse("databases/a/HEAD").unwrap();
        let second = ObjectKey::parse("databases/b/HEAD").unwrap();
        let sibling = ObjectKey::parse("databases/ab/HEAD").unwrap();
        store.create(&first, "a".into()).await.unwrap();
        store.create(&second, "b".into()).await.unwrap();
        store.create(&sibling, "ab".into()).await.unwrap();

        let prefix = ObjectKey::parse("databases/a").unwrap();
        let listed = store.list(&prefix).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key(), &first);

        store.delete(&first).await.unwrap();
        assert!(matches!(
            store.get(&first).await,
            Err(RemoteError::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn remote_memory_rejects_a_range_starting_at_eof() {
        let store = MemoryRemoteStore::new();
        let key = ObjectKey::parse("objects/range-eof").unwrap();
        store.create(&key, "bytes".into()).await.unwrap();
        assert!(matches!(
            store.get_range(&key, 5..6).await,
            Err(RemoteError::RangeOutOfBounds { .. })
        ));
    }
}
