//! Reusable writer-capability checks for memory and real provider jobs.

use futures_util::future;

use crate::format::ObjectKey;

use super::{ObjectVersion, RemoteError, RemoteStore, RemoteStoreMaintenance, Result};

const INITIAL_BODY: &[u8] = b"turso-stream-cas-probe-v1";
const LEFT_BODY: &[u8] = b"turso-stream-cas-probe-left";
const RIGHT_BODY: &[u8] = b"turso-stream-cas-probe-right";

/// Runs the provider-neutral exact-read, range, idempotent-create, and CAS race suite.
pub async fn run_remote_store_conformance<S>(store: &S, probe_key: &ObjectKey) -> Result<()>
where
    S: RemoteStore + RemoteStoreMaintenance,
{
    require_absent(store, probe_key).await?;
    let initial = store.create(probe_key, INITIAL_BODY.into()).await?;
    let result = probe_created_object(store, probe_key, initial).await;
    let cleanup = store.delete(probe_key).await;
    match result {
        Err(error) => Err(error),
        Ok(()) => cleanup,
    }
}

/// Probes writer capabilities without requiring delete permission.
///
/// The caller must use a disposable, lifecycle-covered key because the final probe object remains.
pub async fn probe_writer_capability<S>(store: &S, probe_key: &ObjectKey) -> Result<()>
where
    S: RemoteStore,
{
    require_absent(store, probe_key).await?;
    let initial = store.create(probe_key, INITIAL_BODY.into()).await?;
    probe_created_object(store, probe_key, initial).await
}

async fn require_absent<S>(store: &S, probe_key: &ObjectKey) -> Result<()>
where
    S: RemoteStore,
{
    match store.get(probe_key).await {
        Err(RemoteError::NotFound { .. }) => Ok(()),
        Ok(_) => Err(RemoteError::ProbeKeyInUse {
            key: probe_key.clone(),
        }),
        Err(error) => Err(error),
    }
}

async fn probe_created_object<S>(store: &S, key: &ObjectKey, initial: ObjectVersion) -> Result<()>
where
    S: RemoteStore,
{
    require_token(key, &initial)?;

    let exact = store.get(key).await?;
    ensure(
        exact.body().as_ref() == INITIAL_BODY,
        "exact GET changed bytes",
    )?;
    ensure(exact.version() == &initial, "GET changed the create token")?;

    let range = store.get_range(key, 6..12).await?;
    ensure(
        range.as_ref() == &INITIAL_BODY[6..12],
        "bounded GET changed bytes",
    )?;
    let size = INITIAL_BODY.len() as u64;
    match store.get_range(key, size..size + 1).await {
        Err(RemoteError::RangeOutOfBounds {
            start,
            end,
            size: actual_size,
            ..
        }) if start == size && end == size + 1 && actual_size == size => {}
        Ok(_) => return conformance_error("range GET starting at EOF succeeded"),
        Err(error) => {
            return conformance_error(format!(
                "range GET starting at EOF returned the wrong error: {error}"
            ));
        }
    }

    let repeated = store.create(key, INITIAL_BODY.into()).await?;
    ensure(repeated == initial, "idempotent create changed the token")?;
    match store.create(key, b"different".as_slice().into()).await {
        Err(error) if error.is_create_conflict() => {}
        Ok(_) => return conformance_error("mismatched create succeeded"),
        Err(error) => return Err(error),
    }

    let (left, right) = future::join(
        store.compare_and_swap(key, &initial, LEFT_BODY.into()),
        store.compare_and_swap(key, &initial, RIGHT_BODY.into()),
    )
    .await;
    let (winner_body, winner_version) = one_cas_winner(left, right)?;
    require_token(key, &winner_version)?;

    let final_object = store.get(key).await?;
    ensure(
        final_object.body().as_ref() == winner_body,
        "CAS winner body was not authoritative",
    )?;
    ensure(
        final_object.version() == &winner_version,
        "CAS and GET returned different version tokens",
    )?;
    Ok(())
}

fn one_cas_winner(
    left: Result<ObjectVersion>,
    right: Result<ObjectVersion>,
) -> Result<(&'static [u8], ObjectVersion)> {
    match (left, right) {
        (Ok(version), Err(error)) if error.is_cas_conflict() => Ok((LEFT_BODY, version)),
        (Err(error), Ok(version)) if error.is_cas_conflict() => Ok((RIGHT_BODY, version)),
        (Ok(_), Ok(_)) => conformance_error("two CAS updates from one token both succeeded"),
        (Err(left), Err(_)) if left.is_cas_unsupported() => Err(left),
        (Err(_), Err(right)) if right.is_cas_unsupported() => Err(right),
        (Err(left), Err(right)) => Err(RemoteError::Conformance {
            reason: format!("both CAS updates failed: left={left}; right={right}"),
        }),
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => Err(RemoteError::Conformance {
            reason: format!("CAS loser was not a clean conflict: {error}"),
        }),
    }
}

fn require_token(key: &ObjectKey, version: &ObjectVersion) -> Result<()> {
    if version.is_usable() {
        Ok(())
    } else {
        Err(RemoteError::MissingVersionToken { key: key.clone() })
    }
}

fn ensure(condition: bool, reason: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        conformance_error(reason)
    }
}

fn conformance_error<T>(reason: impl Into<String>) -> Result<T> {
    Err(RemoteError::Conformance {
        reason: reason.into(),
    })
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use async_trait::async_trait;
    use bytes::Bytes;

    use super::*;
    use crate::remote::{
        MemoryRemoteStore, PutPayload, RemoteObject, RemoteObjectMetadata, RemoteStore,
        WriterRemoteStore,
    };

    #[derive(Debug, Default)]
    struct UnsupportedCasStore {
        memory: MemoryRemoteStore,
    }

    #[derive(Debug, Default)]
    struct ForeignCreateRaceStore {
        memory: MemoryRemoteStore,
    }

    #[async_trait]
    impl RemoteStore for UnsupportedCasStore {
        async fn get(&self, key: &ObjectKey) -> Result<RemoteObject> {
            self.memory.get(key).await
        }

        async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
            self.memory.get_range(key, range).await
        }

        async fn create(&self, key: &ObjectKey, body: PutPayload) -> Result<ObjectVersion> {
            self.memory.create(key, body).await
        }

        async fn compare_and_swap(
            &self,
            key: &ObjectKey,
            _expected: &ObjectVersion,
            _body: PutPayload,
        ) -> Result<ObjectVersion> {
            Err(RemoteError::CasUnsupported {
                key: key.clone(),
                reason: "test backend".into(),
            })
        }
    }

    #[async_trait]
    impl RemoteStoreMaintenance for UnsupportedCasStore {
        async fn list(&self, prefix: &ObjectKey) -> Result<Vec<RemoteObjectMetadata>> {
            self.memory.list(prefix).await
        }

        async fn delete(&self, key: &ObjectKey) -> Result<()> {
            self.memory.delete(key).await
        }
    }

    #[async_trait]
    impl RemoteStore for ForeignCreateRaceStore {
        async fn get(&self, key: &ObjectKey) -> Result<RemoteObject> {
            self.memory.get(key).await
        }

        async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
            self.memory.get_range(key, range).await
        }

        async fn create(&self, key: &ObjectKey, body: PutPayload) -> Result<ObjectVersion> {
            self.memory.create(key, "foreign-object".into()).await?;
            self.memory.create(key, body).await
        }

        async fn compare_and_swap(
            &self,
            key: &ObjectKey,
            expected: &ObjectVersion,
            body: PutPayload,
        ) -> Result<ObjectVersion> {
            self.memory.compare_and_swap(key, expected, body).await
        }
    }

    #[async_trait]
    impl RemoteStoreMaintenance for ForeignCreateRaceStore {
        async fn list(&self, prefix: &ObjectKey) -> Result<Vec<RemoteObjectMetadata>> {
            self.memory.list(prefix).await
        }

        async fn delete(&self, key: &ObjectKey) -> Result<()> {
            self.memory.delete(key).await
        }
    }

    #[tokio::test]
    async fn remote_writer_construction_fails_without_cas() {
        let key = ObjectKey::parse("probes/unsupported-cas").unwrap();
        let error = WriterRemoteStore::new(UnsupportedCasStore::default(), &key)
            .await
            .unwrap_err();
        assert!(error.is_cas_unsupported(), "{error}");
    }

    #[tokio::test]
    async fn remote_probe_refuses_to_delete_an_existing_key() {
        let store = MemoryRemoteStore::new();
        let key = ObjectKey::parse("probes/already-used").unwrap();
        store.create(&key, "owner-data".into()).await.unwrap();

        let error = probe_writer_capability(&store, &key).await.unwrap_err();
        assert!(matches!(error, RemoteError::ProbeKeyInUse { .. }));
        assert_eq!(
            store.get(&key).await.unwrap().body(),
            &Bytes::from_static(b"owner-data")
        );
    }

    #[tokio::test]
    async fn remote_writer_cleanup_constructor_leaves_no_probe_object() {
        let store = MemoryRemoteStore::new();
        let key = ObjectKey::parse("probes/cleanup").unwrap();
        let writer = WriterRemoteStore::new_with_cleanup(store, &key)
            .await
            .unwrap();
        assert!(matches!(
            writer.get(&key).await,
            Err(RemoteError::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn remote_probe_does_not_delete_an_object_that_won_the_create_race() {
        let store = ForeignCreateRaceStore::default();
        let key = ObjectKey::parse("probes/create-race").unwrap();

        let error = run_remote_store_conformance(&store, &key)
            .await
            .unwrap_err();
        assert!(error.is_create_conflict(), "{error}");
        assert_eq!(
            store.get(&key).await.unwrap().body(),
            &Bytes::from_static(b"foreign-object")
        );
    }
}
