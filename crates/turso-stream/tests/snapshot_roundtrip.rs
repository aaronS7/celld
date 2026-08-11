#[path = "support/database.rs"]
mod database_support;

use std::{
    collections::BTreeSet,
    io::Write,
    ops::Range,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use bytes::Bytes;
use celld_turso_stream::{
    format::{
        encode_pack_v1, CommitSeq, DatabaseId, EncodedPackV1, Generation, HeadV1, ManifestV1,
        ManifestV1Params, ObjectKey, PackCommitV1, PackKindV1, PackOptionsV1, PackPageV1,
        PackV1Params, MAX_PACK_UNCOMPRESSED_BYTES_V1, PACK_RECORD_HEADER_SIZE_V1,
    },
    remote::{
        MemoryRemoteStore, ObjectVersion, PutPayload, RemoteError, RemoteObject, RemoteStore,
    },
    snapshot::{
        load_restore_plan, prepare_initial_snapshot, publish_initial_snapshot, restore_snapshot,
        InitialSnapshotParams, RestoreRequestV1, SnapshotError,
    },
};
use database_support::{append_turso_row, create_turso_database, query_turso_database};

const GENERATION: &str = "1234567890abcdef1234567890abcdef";

fn identity(name: &str) -> (DatabaseId, Generation) {
    (
        DatabaseId::parse(name).unwrap(),
        Generation::parse(GENERATION).unwrap(),
    )
}

fn encode_delta(
    database_id: &DatabaseId,
    generation: Generation,
    page_size: usize,
    commit_seq: CommitSeq,
    before: &[u8],
    after: &[u8],
) -> (EncodedPackV1, BTreeSet<u32>) {
    let pages = after
        .chunks_exact(page_size)
        .enumerate()
        .filter(|(index, page)| {
            before.get(index * page_size..(index + 1) * page_size) != Some(*page)
        })
        .map(|(index, page)| {
            PackPageV1::new(index as u64 + 1, index as u32 + 1, page.to_vec()).unwrap()
        })
        .collect::<Vec<_>>();
    let page_numbers = pages.iter().map(PackPageV1::page_number).collect();
    let database_size_pages = (after.len() / page_size) as u32;
    let pack = encode_pack_v1(PackV1Params {
        database_id: database_id.clone(),
        generation,
        kind: PackKindV1::Delta,
        page_size: page_size as u32,
        commits: vec![PackCommitV1::new(commit_seq, database_size_pages, pages).unwrap()],
        options: PackOptionsV1::default(),
    })
    .unwrap();
    (pack, page_numbers)
}

#[derive(Debug, Clone, Default)]
struct RecordingStore {
    inner: MemoryRemoteStore,
    gets: Arc<Mutex<Vec<ObjectKey>>>,
}

impl RecordingStore {
    fn get_keys(&self) -> Vec<ObjectKey> {
        self.gets.lock().unwrap().clone()
    }
}

#[async_trait]
impl RemoteStore for RecordingStore {
    async fn get(&self, key: &ObjectKey) -> Result<RemoteObject, RemoteError> {
        self.gets.lock().unwrap().push(key.clone());
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes, RemoteError> {
        self.inner.get_range(key, range).await
    }

    async fn create(
        &self,
        key: &ObjectKey,
        body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        self.inner.create(key, body).await
    }

    async fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: &ObjectVersion,
        body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        self.inner.compare_and_swap(key, expected, body).await
    }
}

#[derive(Debug, Clone)]
struct FailHeadCreate {
    inner: MemoryRemoteStore,
    head_key: ObjectKey,
}

#[async_trait]
impl RemoteStore for FailHeadCreate {
    async fn get(&self, key: &ObjectKey) -> Result<RemoteObject, RemoteError> {
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes, RemoteError> {
        self.inner.get_range(key, range).await
    }

    async fn create(
        &self,
        key: &ObjectKey,
        body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        if key == &self.head_key {
            Err(RemoteError::Internal {
                reason: "injected failure before HEAD",
            })
        } else {
            self.inner.create(key, body).await
        }
    }

    async fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: &ObjectVersion,
        body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        self.inner.compare_and_swap(key, expected, body).await
    }
}

#[tokio::test]
async fn snapshot_memory_roundtrip_preserves_pages_sql_and_exact_keys() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.db");
    let restored = directory.path().join("restored.db");
    let expected_sql = create_turso_database(&source);
    let expected_bytes = std::fs::read(&source).unwrap();
    let (database_id, generation) = identity("snapshot-roundtrip");
    let prepared = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), generation),
    )
    .unwrap();
    let store = RecordingStore::default();

    let published = publish_initial_snapshot(&store, &prepared).await.unwrap();
    let request = RestoreRequestV1::new(database_id.clone(), generation)
        .with_expected_page_size(prepared.manifest().page_size());
    let plan = load_restore_plan(&store, &request).await.unwrap();
    restore_snapshot(&store, &plan, &restored).await.unwrap();

    assert_eq!(std::fs::read(&restored).unwrap(), expected_bytes);
    assert_eq!(query_turso_database(&restored), expected_sql);
    assert_eq!(
        store.get_keys(),
        vec![
            ObjectKey::head(&database_id),
            published.head().manifest_key().clone(),
            published.manifest().base_pack().object_key().clone(),
        ]
    );
}

#[tokio::test]
async fn snapshot_failure_before_head_leaves_no_visible_database() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.db");
    create_turso_database(&source);
    let (database_id, generation) = identity("snapshot-crash");
    let prepared = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), generation),
    )
    .unwrap();
    let store = FailHeadCreate {
        inner: MemoryRemoteStore::new(),
        head_key: ObjectKey::head(&database_id),
    };

    assert!(matches!(
        publish_initial_snapshot(&store, &prepared).await,
        Err(SnapshotError::Remote(RemoteError::Internal { .. }))
    ));
    assert!(matches!(
        store.get(&ObjectKey::head(&database_id)).await,
        Err(RemoteError::NotFound { .. })
    ));
    assert!(store.get(prepared.pack_key()).await.is_ok());
    assert!(store.get(prepared.head().manifest_key()).await.is_ok());
}

#[tokio::test]
async fn snapshot_restore_rejects_wrong_metadata_before_materialization() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.db");
    create_turso_database(&source);
    let (database_id, generation) = identity("snapshot-validation");
    let prepared = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), generation),
    )
    .unwrap();
    let head_bytes = prepared.head().encode().unwrap().into_parts().0;

    let wrong_database = DatabaseId::parse("wrong-database").unwrap();
    let wrong_database_store = MemoryRemoteStore::new();
    wrong_database_store
        .create(&ObjectKey::head(&wrong_database), head_bytes.clone().into())
        .await
        .unwrap();
    assert!(matches!(
        load_restore_plan(
            &wrong_database_store,
            &RestoreRequestV1::new(wrong_database, generation)
        )
        .await,
        Err(SnapshotError::RestoreIdentityMismatch {
            field: "database ID"
        })
    ));

    let head_only_store = MemoryRemoteStore::new();
    head_only_store
        .create(&ObjectKey::head(&database_id), head_bytes.clone().into())
        .await
        .unwrap();
    let wrong_generation = Generation::parse("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
    assert!(matches!(
        load_restore_plan(
            &head_only_store,
            &RestoreRequestV1::new(database_id.clone(), wrong_generation)
        )
        .await,
        Err(SnapshotError::RestoreIdentityMismatch {
            field: "generation"
        })
    ));

    let published_store = MemoryRemoteStore::new();
    publish_initial_snapshot(&published_store, &prepared)
        .await
        .unwrap();
    assert!(matches!(
        load_restore_plan(
            &published_store,
            &RestoreRequestV1::new(database_id.clone(), generation)
                .with_expected_page_size(prepared.manifest().page_size() * 2)
        )
        .await,
        Err(SnapshotError::RestoreIdentityMismatch { field: "page size" })
    ));

    let corrupt_manifest_store = MemoryRemoteStore::new();
    corrupt_manifest_store
        .create(
            prepared.head().manifest_key(),
            b"corrupt manifest".to_vec().into(),
        )
        .await
        .unwrap();
    corrupt_manifest_store
        .create(&ObjectKey::head(&database_id), head_bytes.into())
        .await
        .unwrap();
    assert!(matches!(
        load_restore_plan(
            &corrupt_manifest_store,
            &RestoreRequestV1::new(database_id, generation)
        )
        .await,
        Err(SnapshotError::Format(
            celld_turso_stream::format::FormatError::HashMismatch { object: "manifest" }
        ))
    ));
    assert!(!directory.path().join("must-not-exist.db").exists());
}

#[tokio::test]
async fn snapshot_restore_cross_checks_manifest_and_pack_page_sizes_before_rename() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.db");
    let restored = directory.path().join("restored.db");
    create_turso_database(&source);
    let (database_id, generation) = identity("snapshot-page-size");
    let prepared = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), generation),
    )
    .unwrap();
    let source_store = MemoryRemoteStore::new();
    publish_initial_snapshot(&source_store, &prepared)
        .await
        .unwrap();
    let pack_body = source_store
        .get(prepared.pack_key())
        .await
        .unwrap()
        .body()
        .clone();

    let original = prepared.manifest();
    let wrong_manifest = ManifestV1::new(ManifestV1Params {
        database_id: database_id.clone(),
        generation,
        revision: original.revision(),
        commit_seq: original.commit_seq(),
        page_size: original.page_size() / 2,
        database_size_pages: original.database_size_pages(),
        base_pack: original.base_pack().clone(),
        delta_packs: Vec::new(),
        page_one: original.page_one().clone(),
    })
    .unwrap();
    let wrong_head = HeadV1::for_manifest(&wrong_manifest).unwrap();
    let store = MemoryRemoteStore::new();
    store
        .create(prepared.pack_key(), pack_body.into())
        .await
        .unwrap();
    store
        .create(
            wrong_head.manifest_key(),
            wrong_manifest.encode().unwrap().into_parts().0.into(),
        )
        .await
        .unwrap();
    store
        .create(
            &ObjectKey::head(&database_id),
            wrong_head.encode().unwrap().into_parts().0.into(),
        )
        .await
        .unwrap();

    let plan = load_restore_plan(&store, &RestoreRequestV1::new(database_id, generation))
        .await
        .unwrap();
    assert!(matches!(
        restore_snapshot(&store, &plan, &restored).await,
        Err(SnapshotError::RestoreIdentityMismatch {
            field: "pack page size"
        })
    ));
    assert!(!restored.exists());
}

#[tokio::test]
async fn snapshot_initial_head_is_create_only() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.db");
    create_turso_database(&source);
    let database_id = DatabaseId::parse("snapshot-create-only").unwrap();
    let first_generation = Generation::parse(GENERATION).unwrap();
    let second_generation = Generation::parse("abcdefabcdefabcdefabcdefabcdefab").unwrap();
    let first = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), first_generation),
    )
    .unwrap();
    let second = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), second_generation),
    )
    .unwrap();
    let store = MemoryRemoteStore::new();

    publish_initial_snapshot(&store, &first).await.unwrap();
    assert!(matches!(
        publish_initial_snapshot(&store, &second).await,
        Err(SnapshotError::Remote(RemoteError::CreateConflict { .. }))
    ));
    let visible = store.get(&ObjectKey::head(&database_id)).await.unwrap();
    assert_eq!(
        HeadV1::decode(visible.body()).unwrap().generation(),
        first_generation
    );
}

#[tokio::test]
async fn snapshot_restore_applies_delta_packs_in_manifest_order() {
    let directory = tempfile::tempdir().unwrap();
    let base_path = directory.path().join("base.db");
    let first_path = directory.path().join("first.db");
    let current_path = directory.path().join("current.db");
    let restored_path = directory.path().join("restored.db");
    create_turso_database(&base_path);
    std::fs::copy(&base_path, &first_path).unwrap();
    append_turso_row(&first_path, 241);
    std::fs::copy(&first_path, &current_path).unwrap();
    let expected_sql = append_turso_row(&current_path, 242);
    let base_bytes = std::fs::read(&base_path).unwrap();
    let first_bytes = std::fs::read(&first_path).unwrap();
    let current_bytes = std::fs::read(&current_path).unwrap();
    let (database_id, generation) = identity("snapshot-delta-chain");
    let prepared = prepare_initial_snapshot(
        &base_path,
        InitialSnapshotParams::new(database_id.clone(), generation),
    )
    .unwrap();
    let store = MemoryRemoteStore::new();
    publish_initial_snapshot(&store, &prepared).await.unwrap();

    let page_size = prepared.manifest().page_size() as usize;
    let first_commit = prepared.manifest().commit_seq().checked_next().unwrap();
    let second_commit = first_commit.checked_next().unwrap();
    let (first_delta, first_pages) = encode_delta(
        &database_id,
        generation,
        page_size,
        first_commit,
        &base_bytes,
        &first_bytes,
    );
    let (second_delta, second_pages) = encode_delta(
        &database_id,
        generation,
        page_size,
        second_commit,
        &first_bytes,
        &current_bytes,
    );
    assert!(first_pages.intersection(&second_pages).next().is_some());
    let database_size_pages = (current_bytes.len() / page_size) as u32;
    let page_one = if second_delta.index().find_page(1, second_commit).is_some() {
        second_delta.page_one_locator().unwrap()
    } else if first_delta.index().find_page(1, first_commit).is_some() {
        first_delta.page_one_locator().unwrap()
    } else {
        prepared.manifest().page_one().clone()
    };
    let first_reference = first_delta.pack_ref().unwrap();
    let second_reference = second_delta.pack_ref().unwrap();
    let manifest = ManifestV1::new(ManifestV1Params {
        database_id: database_id.clone(),
        generation,
        revision: prepared
            .manifest()
            .revision()
            .checked_next()
            .unwrap()
            .checked_next()
            .unwrap(),
        commit_seq: second_commit,
        page_size: page_size as u32,
        database_size_pages,
        base_pack: prepared.manifest().base_pack().clone(),
        delta_packs: vec![second_reference.clone(), first_reference.clone()],
        page_one,
    })
    .unwrap();
    let head = HeadV1::for_manifest(&manifest).unwrap();
    store
        .create(
            first_reference.object_key(),
            first_delta.into_bytes().into(),
        )
        .await
        .unwrap();
    store
        .create(
            second_reference.object_key(),
            second_delta.into_bytes().into(),
        )
        .await
        .unwrap();
    store
        .create(
            head.manifest_key(),
            manifest.encode().unwrap().into_parts().0.into(),
        )
        .await
        .unwrap();
    let head_key = ObjectKey::head(&database_id);
    let current_head = store.get(&head_key).await.unwrap();
    store
        .compare_and_swap(
            &head_key,
            current_head.version(),
            head.encode().unwrap().into_parts().0.into(),
        )
        .await
        .unwrap();

    let plan = load_restore_plan(&store, &RestoreRequestV1::new(database_id, generation))
        .await
        .unwrap();
    assert_eq!(
        plan.packs()
            .map(|pack| pack.object_key().clone())
            .collect::<Vec<_>>(),
        vec![
            prepared.manifest().base_pack().object_key().clone(),
            first_reference.object_key().clone(),
            second_reference.object_key().clone(),
        ]
    );
    restore_snapshot(&store, &plan, &restored_path)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&restored_path).unwrap(), current_bytes);
    assert_eq!(query_turso_database(&restored_path), expected_sql);
}

#[test]
fn snapshot_preparation_rejects_a_nonempty_wal_sidecar() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.db");
    create_turso_database(&source);
    let mut wal_path = source.as_os_str().to_os_string();
    wal_path.push("-wal");
    std::fs::write(&wal_path, b"uncheckpointed").unwrap();
    let (database_id, generation) = identity("snapshot-sidecar");

    assert!(matches!(
        prepare_initial_snapshot(&source, InitialSnapshotParams::new(database_id, generation)),
        Err(SnapshotError::UncheckpointedSidecar { .. })
    ));
}

#[test]
fn snapshot_preparation_rejects_images_above_the_v1_base_pack_limit() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("oversized.db");
    let page_size = 512u64;
    let record_size = page_size + PACK_RECORD_HEADER_SIZE_V1 as u64;
    let page_count = MAX_PACK_UNCOMPRESSED_BYTES_V1 / record_size + 1;
    let mut header = [0u8; 100];
    header[..16].copy_from_slice(b"SQLite format 3\0");
    header[16..18].copy_from_slice(&(page_size as u16).to_be_bytes());
    header[18] = 1;
    header[19] = 1;
    let mut file = std::fs::File::create(&source).unwrap();
    file.write_all(&header).unwrap();
    file.set_len(page_count * page_size).unwrap();
    drop(file);
    let (database_id, generation) = identity("snapshot-oversized");

    assert!(matches!(
        prepare_initial_snapshot(&source, InitialSnapshotParams::new(database_id, generation)),
        Err(SnapshotError::Format(
            celld_turso_stream::format::FormatError::PackLimitExceeded {
                resource: "decoded pack",
                ..
            }
        ))
    ));
}
