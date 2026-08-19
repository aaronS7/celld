#[path = "support/database.rs"]
mod database_support;

use std::{
    io::{ErrorKind, Seek, SeekFrom, Write},
    ops::Range,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use celld_turso_stream::{
    cache::{CacheIdentity, CacheLookup, ManifestCache, PageNumber, StoreIfMissing},
    format::{
        encode_pack_v1, CommitSeq, DatabaseId, EncodedPackV1, FormatError, Generation, HeadV1,
        ManifestV1, ManifestV1Params, ObjectKey, PackCommitV1, PackKindV1, PackOptionsV1,
        PackPageV1, PackV1Params, Revision, Sha256Hash, MAX_PACK_BYTES_V1,
    },
    reader::{
        open_lazy_database, AsyncCompletionBridge, BridgeConfig, LazyDatabase, LazyDatabaseStorage,
        LazyOpenOptions, PageResolver, ReaderError, ReaderFailureKind, ReaderRequest,
    },
    remote::{
        MemoryRemoteStore, ObjectVersion, PutPayload, RemoteError, RemoteObject,
        RemoteObjectMetadata, RemoteStore,
    },
    snapshot::{
        load_restore_plan, prepare_initial_snapshot, publish_initial_snapshot, restore_snapshot,
        InitialSnapshotParams, PreparedInitialSnapshot, RestoreRequestV1, SnapshotError,
    },
};
use database_support::{create_schema_heavy_turso_database, create_turso_database, QuerySummary};
use turso_core::{
    io::FileSyncType, Buffer, CheckpointMode, Completion, CompletionError, Database, DatabaseOpts,
    DatabaseStorage, IOContext, IOResult, LimboError, OpenDbAsyncState, OpenFlags, PlatformIO,
    StepResult, IO,
};

const GENERATION: &str = "1234567890abcdef1234567890abcdef";

#[derive(Debug, Clone, PartialEq, Eq)]
enum RemoteOperation {
    Get(ObjectKey),
    Range(ObjectKey, Range<u64>),
    Create(ObjectKey),
    CompareAndSwap(ObjectKey),
}

#[derive(Debug, Clone)]
struct RecordingStore {
    inner: MemoryRemoteStore,
    operations: Arc<Mutex<Vec<RemoteOperation>>>,
    corrupt_ranges: Arc<AtomicBool>,
    reject_ranges: Arc<AtomicBool>,
}

impl RecordingStore {
    fn new(inner: MemoryRemoteStore) -> Self {
        Self {
            inner,
            operations: Arc::new(Mutex::new(Vec::new())),
            corrupt_ranges: Arc::new(AtomicBool::new(false)),
            reject_ranges: Arc::new(AtomicBool::new(false)),
        }
    }

    fn operations(&self) -> Vec<RemoteOperation> {
        self.operations.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.operations.lock().unwrap().clear();
    }

    fn corrupt_ranges(&self) {
        self.corrupt_ranges.store(true, Ordering::Release);
    }

    fn reject_ranges(&self) {
        self.reject_ranges.store(true, Ordering::Release);
    }
}

#[async_trait]
impl RemoteStore for RecordingStore {
    async fn get(&self, key: &ObjectKey) -> Result<RemoteObject, RemoteError> {
        self.operations
            .lock()
            .unwrap()
            .push(RemoteOperation::Get(key.clone()));
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes, RemoteError> {
        self.operations
            .lock()
            .unwrap()
            .push(RemoteOperation::Range(key.clone(), range.clone()));
        if self.reject_ranges.load(Ordering::Acquire) {
            return Err(RemoteError::RangeOutOfBounds {
                key: key.clone(),
                start: range.start,
                end: range.end,
                size: range.start,
            });
        }
        let bytes = self.inner.get_range(key, range).await?;
        if !self.corrupt_ranges.load(Ordering::Acquire) {
            return Ok(bytes);
        }
        let mut corrupted = bytes.to_vec();
        if let Some(first) = corrupted.first_mut() {
            *first ^= 0x80;
        }
        Ok(Bytes::from(corrupted))
    }

    async fn create(
        &self,
        key: &ObjectKey,
        body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        self.operations
            .lock()
            .unwrap()
            .push(RemoteOperation::Create(key.clone()));
        self.inner.create(key, body).await
    }

    async fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: &ObjectVersion,
        body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        self.operations
            .lock()
            .unwrap()
            .push(RemoteOperation::CompareAndSwap(key.clone()));
        self.inner.compare_and_swap(key, expected, body).await
    }
}

#[derive(Debug)]
struct ExternalStoreProbe;

#[async_trait]
impl RemoteStore for ExternalStoreProbe {
    async fn get(&self, _key: &ObjectKey) -> Result<RemoteObject, RemoteError> {
        Ok(RemoteObject::from_parts(
            Bytes::from_static(b"external"),
            ObjectVersion::from_parts(Some("etag".to_owned()), None),
        ))
    }

    async fn get_range(&self, _key: &ObjectKey, _range: Range<u64>) -> Result<Bytes, RemoteError> {
        Ok(Bytes::from_static(b"range"))
    }

    async fn create(
        &self,
        _key: &ObjectKey,
        _body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        Ok(ObjectVersion::default())
    }

    async fn compare_and_swap(
        &self,
        _key: &ObjectKey,
        _expected: &ObjectVersion,
        _body: PutPayload,
    ) -> Result<ObjectVersion, RemoteError> {
        Ok(ObjectVersion::default())
    }
}

#[tokio::test]
async fn public_remote_results_support_external_store_implementations() {
    let key = ObjectKey::head(&DatabaseId::parse("external-store-probe").unwrap());
    let object = RemoteStore::get(&ExternalStoreProbe, &key).await.unwrap();
    assert_eq!(object.body(), b"external".as_slice());
    assert_eq!(object.version().e_tag(), Some("etag"));

    let metadata = RemoteObjectMetadata::from_parts(
        key.clone(),
        object.body().len() as u64,
        object.version().clone(),
    );
    assert_eq!(metadata.key(), &key);
    assert_eq!(metadata.size(), 8);
    assert_eq!(metadata.version().e_tag(), Some("etag"));
}

struct Fixture {
    _directory: tempfile::TempDir,
    cache_root: std::path::PathBuf,
    database_id: DatabaseId,
    generation: Generation,
    expected: QuerySummary,
    snapshot: PreparedInitialSnapshot,
    store: RecordingStore,
}

impl Fixture {
    async fn publish(name: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source.db");
        let cache_root = directory.path().join("cache");
        let expected = create_turso_database(&source);
        let database_id = DatabaseId::parse(name).unwrap();
        let generation = Generation::parse(GENERATION).unwrap();
        let snapshot = prepare_initial_snapshot(
            &source,
            InitialSnapshotParams::new(database_id.clone(), generation),
        )
        .unwrap();
        let inner = MemoryRemoteStore::new();
        publish_initial_snapshot(&inner, &snapshot).await.unwrap();
        std::fs::remove_file(source).unwrap();
        let store = RecordingStore::new(inner);
        Self {
            _directory: directory,
            cache_root,
            database_id,
            generation,
            expected,
            snapshot,
            store,
        }
    }

    fn options(&self) -> LazyOpenOptions {
        LazyOpenOptions::new(ReaderRequest::new(
            self.database_id.clone(),
            self.generation,
            &self.cache_root,
        ))
    }

    async fn open(&self) -> Result<LazyDatabase, ReaderError> {
        open_lazy_database(Arc::new(self.store.clone()), self.options()).await
    }
}

async fn publish_encoded_view(
    database_id: &DatabaseId,
    manifest: &ManifestV1,
    packs: &[EncodedPackV1],
) -> RecordingStore {
    let head = HeadV1::for_manifest(manifest).unwrap();
    let store = MemoryRemoteStore::new();
    for pack in packs {
        store
            .create(
                pack.pack_ref().unwrap().object_key(),
                Bytes::copy_from_slice(pack.bytes()).into(),
            )
            .await
            .unwrap();
    }
    store
        .create(
            head.manifest_key(),
            Bytes::from(manifest.encode().unwrap().into_parts().0).into(),
        )
        .await
        .unwrap();
    store
        .create(
            &ObjectKey::head(database_id),
            Bytes::from(head.encode().unwrap().into_parts().0).into(),
        )
        .await
        .unwrap();
    RecordingStore::new(store)
}

fn truncation_history(
    name: &str,
    split_delta_packs: bool,
) -> (DatabaseId, Generation, ManifestV1, Vec<EncodedPackV1>) {
    let database_id = DatabaseId::parse(name).unwrap();
    let generation = Generation::parse(GENERATION).unwrap();
    let page_size = 512_u32;
    let mut page_one = vec![0; page_size as usize];
    page_one[..16].copy_from_slice(b"SQLite format 3\0");
    page_one[16..18].copy_from_slice(&(page_size as u16).to_be_bytes());

    let base = encode_pack_v1(PackV1Params {
        database_id: database_id.clone(),
        generation,
        kind: PackKindV1::Base,
        page_size,
        commits: vec![PackCommitV1::new(
            CommitSeq::new(1),
            3,
            vec![
                PackPageV1::snapshot(1, page_one.clone()).unwrap(),
                PackPageV1::snapshot(2, vec![0x22; page_size as usize]).unwrap(),
                PackPageV1::snapshot(3, vec![0x33; page_size as usize]).unwrap(),
            ],
        )
        .unwrap()],
        options: PackOptionsV1::default(),
    })
    .unwrap();
    let shrink = PackCommitV1::new(
        CommitSeq::new(2),
        1,
        vec![PackPageV1::new(4, 1, page_one).unwrap()],
    )
    .unwrap();
    let grow = PackCommitV1::new(
        CommitSeq::new(3),
        3,
        vec![PackPageV1::new(5, 3, vec![0x53; page_size as usize]).unwrap()],
    )
    .unwrap();

    let (delta_packs, page_one, packs) = if split_delta_packs {
        let shrink = encode_pack_v1(PackV1Params {
            database_id: database_id.clone(),
            generation,
            kind: PackKindV1::Delta,
            page_size,
            commits: vec![shrink],
            options: PackOptionsV1::default(),
        })
        .unwrap();
        let grow = encode_pack_v1(PackV1Params {
            database_id: database_id.clone(),
            generation,
            kind: PackKindV1::Delta,
            page_size,
            commits: vec![grow],
            options: PackOptionsV1::default(),
        })
        .unwrap();
        (
            vec![grow.pack_ref().unwrap(), shrink.pack_ref().unwrap()],
            shrink.page_one_locator().unwrap(),
            vec![base, shrink, grow],
        )
    } else {
        let history = encode_pack_v1(PackV1Params {
            database_id: database_id.clone(),
            generation,
            kind: PackKindV1::Delta,
            page_size,
            commits: vec![shrink, grow],
            options: PackOptionsV1::default(),
        })
        .unwrap();
        (
            vec![history.pack_ref().unwrap()],
            history.page_one_locator().unwrap(),
            vec![base, history],
        )
    };
    let base_pack = packs[0].pack_ref().unwrap();
    let manifest = ManifestV1::new(ManifestV1Params {
        database_id: database_id.clone(),
        generation,
        revision: Revision::new(1),
        commit_seq: CommitSeq::new(3),
        page_size,
        database_size_pages: 3,
        base_pack,
        delta_packs,
        page_one,
    })
    .unwrap();
    (database_id, generation, manifest, packs)
}

async fn query_summary(database: &LazyDatabase) -> QuerySummary {
    let connection = database.connect().unwrap();
    let mut statement = connection
        .prepare("SELECT count(*), sum(id), sum(length(value)) FROM items")
        .unwrap();
    match database.step(&mut statement).await.unwrap() {
        StepResult::Row => {
            let row = statement.row().unwrap();
            QuerySummary {
                row_count: row.get(0).unwrap(),
                id_sum: row.get(1).unwrap(),
                value_bytes: row.get(2).unwrap(),
            }
        }
        result => panic!("summary query returned {result:?}"),
    }
}

async fn query_string(database: &LazyDatabase, sql: &str) -> String {
    let connection = database.connect().unwrap();
    let mut statement = connection.prepare(sql).unwrap();
    match database.step(&mut statement).await.unwrap() {
        StepResult::Row => statement.row().unwrap().get(0).unwrap(),
        result => panic!("string query returned {result:?}"),
    }
}

#[tokio::test]
async fn lazy_rejects_authenticated_oversized_pack_before_range_io() {
    let fixture = Fixture::publish("lazy-oversized-pack-metadata").await;
    let encoded_manifest = fixture.snapshot.manifest().encode().unwrap();
    let old_manifest_hash = encoded_manifest.sha256();
    let manifest_text = String::from_utf8(encoded_manifest.into_parts().0).unwrap();
    let old_size = fixture.snapshot.manifest().base_pack().size_bytes();
    let old_size_field = format!("\"size_bytes\":{old_size}");
    assert_eq!(manifest_text.matches(&old_size_field).count(), 1);
    let malformed_manifest = manifest_text
        .replacen(
            &old_size_field,
            &format!("\"size_bytes\":{}", MAX_PACK_BYTES_V1 + 1),
            1,
        )
        .into_bytes();
    let malformed_manifest_hash = Sha256Hash::digest(&malformed_manifest);

    let encoded_head = fixture.snapshot.head().encode().unwrap();
    let head_text = String::from_utf8(encoded_head.into_parts().0).unwrap();
    assert_eq!(head_text.matches(&old_manifest_hash.to_string()).count(), 2);
    let malformed_head = head_text
        .replace(
            &old_manifest_hash.to_string(),
            &malformed_manifest_hash.to_string(),
        )
        .into_bytes();

    let inner = MemoryRemoteStore::new();
    inner
        .create(
            &ObjectKey::manifest(
                &fixture.database_id,
                fixture.generation,
                fixture.snapshot.manifest().revision(),
                malformed_manifest_hash,
            ),
            Bytes::from(malformed_manifest).into(),
        )
        .await
        .unwrap();
    inner
        .create(
            &ObjectKey::head(&fixture.database_id),
            Bytes::from(malformed_head).into(),
        )
        .await
        .unwrap();
    let store = RecordingStore::new(inner);

    assert!(matches!(
        open_lazy_database(Arc::new(store.clone()), fixture.options()).await,
        Err(ReaderError::Format(FormatError::PackLimitExceeded {
            resource: "object",
            actual,
            maximum: MAX_PACK_BYTES_V1,
        })) if actual == MAX_PACK_BYTES_V1 + 1
    ));
    assert!(store
        .operations()
        .iter()
        .all(|operation| !matches!(operation, RemoteOperation::Range(_, _))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_open_queries_without_a_local_image_and_warms_exact_pages() {
    let fixture = Fixture::publish("lazy-point-query").await;
    assert!(!fixture.cache_root.exists());

    let database = fixture.open().await.unwrap();
    let value = query_string(&database, "SELECT value FROM items WHERE id = 173").await;
    assert!(value.starts_with("value-173-"));

    let cold_operations = fixture.store.operations();
    let full_gets: Vec<_> = cold_operations
        .iter()
        .filter_map(|operation| match operation {
            RemoteOperation::Get(key) => Some(key),
            _ => None,
        })
        .collect();
    assert_eq!(
        full_gets,
        [
            &ObjectKey::head(&fixture.database_id),
            fixture.snapshot.head().manifest_key(),
        ]
    );
    assert!(cold_operations
        .iter()
        .any(|operation| matches!(operation, RemoteOperation::Range(_, _))));
    assert!(!cold_operations.iter().any(|operation| {
        matches!(operation, RemoteOperation::Get(key) if key == fixture.snapshot.pack_key())
    }));

    let before_warm_query = fixture.store.operations();
    assert_eq!(
        query_string(&database, "SELECT value FROM items WHERE id = 173").await,
        value
    );
    assert_eq!(fixture.store.operations(), before_warm_query);

    assert_eq!(query_summary(&database).await, fixture.expected);
    assert_eq!(
        query_string(&database, "PRAGMA integrity_check").await,
        "ok"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_open_drives_remote_schema_pages_beyond_page_one() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("schema.db");
    let cache_root = directory.path().join("cache");
    create_schema_heavy_turso_database(&source);
    let database_id = DatabaseId::parse("lazy-schema-spill").unwrap();
    let generation = Generation::parse(GENERATION).unwrap();
    let snapshot = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), generation),
    )
    .unwrap();
    assert!(snapshot.manifest().database_size_pages() > 2);
    let inner = MemoryRemoteStore::new();
    publish_initial_snapshot(&inner, &snapshot).await.unwrap();
    std::fs::remove_file(source).unwrap();
    let store = RecordingStore::new(inner);

    let database = open_lazy_database(
        Arc::new(store.clone()),
        LazyOpenOptions::new(ReaderRequest::new(database_id, generation, cache_root)),
    )
    .await
    .unwrap();

    let ranges = store
        .operations()
        .into_iter()
        .filter(|operation| matches!(operation, RemoteOperation::Range(_, _)))
        .count();
    assert!(
        ranges > 1,
        "schema loading did not fetch beyond the page-one bootstrap"
    );
    let connection = database.connect().unwrap();
    connection
        .prepare("SELECT payload_095 FROM schema_spill_095")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_corrupt_page_one_is_rejected_before_turso_opens() {
    let fixture = Fixture::publish("lazy-corrupt-page-one").await;
    fixture.store.corrupt_ranges();

    let error = fixture.open().await.unwrap_err();
    assert!(matches!(
        error,
        ReaderError::Format(celld_turso_stream::format::FormatError::HashMismatch {
            object: "pack chunk"
        })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_checkpoint_storage_methods_are_local_only() {
    let fixture = Fixture::publish("lazy-local-checkpoint").await;
    let database = fixture.open().await.unwrap();
    let storage = database.storage();
    let page_size = fixture.snapshot.manifest().page_size() as usize;
    let pinned_hash = storage.resolver().view().manifest_sha256();
    fixture.store.clear();

    let header = Arc::new(Buffer::new_temporary(100));
    storage
        .read_header(Completion::new_read(header.clone(), |_| None))
        .unwrap()
        .await
        .unwrap();
    assert_eq!(&header.as_slice()[..16], b"SQLite format 3\0");

    let page_two_bytes = vec![0x5a; page_size];
    storage
        .write_page(
            2,
            Arc::new(Buffer::new(page_two_bytes.clone())),
            &IOContext::default(),
            Completion::new_write(|_| {}),
        )
        .unwrap()
        .await
        .unwrap();
    storage
        .write_pages(
            3,
            page_size,
            vec![
                Arc::new(Buffer::new(vec![0x31; page_size])),
                Arc::new(Buffer::new(vec![0x32; page_size])),
            ],
            &IOContext::default(),
            Completion::new_write(|_| {}),
        )
        .unwrap()
        .await
        .unwrap();
    storage
        .sync(Completion::new_sync(|_| {}), FileSyncType::Fsync)
        .unwrap()
        .await
        .unwrap();
    let size = storage.size().unwrap();
    storage
        .truncate(size as usize, Completion::new_trunc(|_| {}))
        .unwrap()
        .await
        .unwrap();

    let page_two = Arc::new(Buffer::new_temporary(page_size));
    storage
        .read_page(
            2,
            &IOContext::default(),
            Completion::new_read(page_two.clone(), |_| None),
        )
        .unwrap()
        .await
        .unwrap();
    assert_eq!(page_two.as_slice(), page_two_bytes);
    assert_eq!(storage.resolver().view().manifest_sha256(), pinned_hash);
    assert!(fixture.store.operations().is_empty());
}

#[tokio::test]
async fn lazy_managed_checkpoint_finishes_without_remote_io_on_current_thread() {
    let fixture = Fixture::publish("lazy-managed-checkpoint").await;
    let database = fixture.open().await.unwrap();
    let writer = database.connect().unwrap();
    let mut statement = writer
        .prepare("INSERT INTO items VALUES (9001, 'managed-checkpoint')")
        .unwrap();
    assert!(matches!(
        database.step(&mut statement).await.unwrap(),
        StepResult::Done
    ));
    drop(statement);
    let upper_bound = writer.wal_state().unwrap().max_frame;
    assert!(upper_bound > 0);
    let pinned_hash = database.storage().resolver().view().manifest_sha256();
    fixture.store.clear();

    let result = tokio::time::timeout(
        Duration::from_secs(3),
        database.checkpoint(
            &writer,
            CheckpointMode::Truncate {
                upper_bound_inclusive: Some(upper_bound),
            },
        ),
    )
    .await
    .expect("managed checkpoint stalled the current-thread runtime")
    .unwrap();

    assert!(result.everything_backfilled());
    assert!(fixture.store.operations().is_empty());
    assert_eq!(
        database.storage().resolver().view().manifest_sha256(),
        pinned_hash
    );
}

#[tokio::test]
async fn lazy_checkpoint_page_corruption_never_resurrects_pinned_remote_bytes() {
    let fixture = Fixture::publish("lazy-checkpoint-local-provenance").await;
    let database = fixture.open().await.unwrap();
    let writer = database.connect().unwrap();
    let mut statement = writer
        .prepare("INSERT INTO items VALUES (9003, 'local-authority')")
        .unwrap();
    assert!(matches!(
        database.step(&mut statement).await.unwrap(),
        StepResult::Done
    ));
    drop(statement);
    let upper_bound = writer.wal_state().unwrap().max_frame;
    let result = database
        .checkpoint(
            &writer,
            CheckpointMode::Truncate {
                upper_bound_inclusive: Some(upper_bound),
            },
        )
        .await
        .unwrap();
    assert!(result.everything_backfilled());

    let base_path = database.storage().resolver().cache().base_path().to_owned();
    drop(writer);
    drop(database);
    let base = std::fs::OpenOptions::new()
        .write(true)
        .open(base_path)
        .unwrap();
    base.set_len(0).unwrap();
    base.sync_data().unwrap();
    drop(base);

    for _ in 0..2 {
        fixture.store.clear();
        assert!(matches!(
            fixture.open().await,
            Err(ReaderError::MissingPage { page_number: 1 })
        ));
        assert!(fixture
            .store
            .operations()
            .iter()
            .all(|operation| !matches!(operation, RemoteOperation::Range(_, _))));
    }
}

async fn prepare_direct_checkpoint(
    fixture_name: &str,
) -> (Fixture, Arc<turso_core::Connection>, u64) {
    let fixture = Fixture::publish(fixture_name).await;
    let options = fixture.options();
    let resolver = PageResolver::pin(Arc::new(fixture.store.clone()), options.reader())
        .await
        .unwrap();
    let storage = Arc::new(LazyDatabaseStorage::new(
        resolver,
        AsyncCompletionBridge::new(BridgeConfig::default()).unwrap(),
    ));
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let path = storage.resolver().cache().base_path().to_str().unwrap();
    let erased: Arc<dyn DatabaseStorage> = storage.clone();
    let mut state = OpenDbAsyncState::new();
    let database = loop {
        match Database::open_with_flags_async(
            &mut state,
            io.clone(),
            path,
            erased.clone(),
            OpenFlags::Create,
            DatabaseOpts::new(),
            None,
            None,
        )
        .unwrap()
        {
            IOResult::Done(database) => break database,
            IOResult::IO(completions) => {
                let explicit_yield = completions.is_explicit_yield();
                storage
                    .bridge()
                    .drive(io.as_ref(), completions)
                    .await
                    .unwrap();
                if explicit_yield {
                    tokio::task::yield_now().await;
                }
            }
        }
    };

    let writer = database.connect().unwrap();
    writer.wal_auto_actions_disable();
    let mut statement = writer
        .prepare("INSERT INTO items VALUES (9002, 'direct-checkpoint')")
        .unwrap();
    loop {
        match statement.step().unwrap() {
            StepResult::IO => {
                storage
                    .bridge()
                    .drive(io.as_ref(), statement.take_io_completions().unwrap())
                    .await
                    .unwrap();
            }
            StepResult::Yield => {
                io.step().unwrap();
                tokio::task::yield_now().await;
            }
            StepResult::Done => break,
            result => panic!("insert returned {result:?}"),
        }
    }
    let upper_bound = writer.wal_state().unwrap().max_frame;
    fixture.store.clear();
    (fixture, writer, upper_bound)
}

#[test]
fn directly_constructed_storage_supports_a_current_thread_checkpoint() {
    let (finished_tx, finished_rx) = std::sync::mpsc::sync_channel(0);
    let worker = std::thread::spawn(move || {
        let succeeded = std::panic::catch_unwind(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let (fixture, writer, upper_bound) =
                        prepare_direct_checkpoint("lazy-direct-checkpoint").await;
                    let result = writer
                        .checkpoint(CheckpointMode::Truncate {
                            upper_bound_inclusive: Some(upper_bound),
                        })
                        .unwrap();
                    assert!(result.everything_backfilled());
                    assert!(fixture.store.operations().is_empty());
                });
        })
        .is_ok();
        finished_tx.send(succeeded).unwrap();
    });

    let succeeded = finished_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("direct checkpoint stalled its current-thread runtime");
    worker.join().unwrap();
    assert!(succeeded, "direct checkpoint worker panicked");
}

#[test]
fn directly_constructed_storage_supports_a_single_worker_checkpoint() {
    let (finished_tx, finished_rx) = std::sync::mpsc::sync_channel(0);
    let worker = std::thread::spawn(move || {
        let succeeded = std::panic::catch_unwind(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let (fixture, writer, upper_bound) =
                        prepare_direct_checkpoint("lazy-single-worker-checkpoint").await;
                    let result = tokio::spawn(async move {
                        writer
                            .checkpoint(CheckpointMode::Truncate {
                                upper_bound_inclusive: Some(upper_bound),
                            })
                            .unwrap()
                    })
                    .await
                    .unwrap();
                    assert!(result.everything_backfilled());
                    assert!(fixture.store.operations().is_empty());
                });
        })
        .is_ok();
        finished_tx.send(succeeded).unwrap();
    });

    let succeeded = finished_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("direct checkpoint starved its only runtime worker");
    worker.join().unwrap();
    assert!(succeeded, "direct checkpoint worker panicked");
}

#[tokio::test]
async fn lazy_bridge_cancellation_and_errors_complete_once_without_waiters() {
    let bridge = AsyncCompletionBridge::new(BridgeConfig::new(4, None)).unwrap();
    let callbacks = Arc::new(AtomicUsize::new(0));
    let mut completions = Vec::new();
    for index in 0..4 {
        let callbacks = callbacks.clone();
        let completion = Completion::new_write(move |_| {
            callbacks.fetch_add(1, Ordering::SeqCst);
        });
        let completion = bridge.submit(completion, async move {
            if index % 2 == 0 {
                std::future::pending().await
            } else {
                Err(turso_core::CompletionError::IOError(
                    std::io::ErrorKind::Other,
                    "injected",
                ))
            }
        });
        completions.push(completion);
    }
    for completion in completions.iter().step_by(2) {
        completion.abort();
    }
    for completion in completions {
        assert!(completion.await.is_err());
    }
    bridge.wait_idle().await;
    assert_eq!(callbacks.load(Ordering::SeqCst), 4);
    assert_eq!(bridge.pending_count(), 0);
}

#[tokio::test]
async fn lazy_resolver_never_serves_corrupt_demanded_ranges() {
    let fixture = Fixture::publish("lazy-corrupt-demand").await;
    let resolver = celld_turso_stream::reader::PageResolver::pin(
        Arc::new(fixture.store.clone()),
        fixture.options().reader(),
    )
    .await
    .unwrap();
    fixture.store.corrupt_ranges();
    let page = PageNumber::new(2).unwrap();
    let page_size = resolver.view().manifest().page_size() as usize;
    let untouched = vec![0xa5; page_size];
    let destination = Arc::new(Buffer::new(untouched.clone()));
    let storage = LazyDatabaseStorage::new(
        resolver.clone(),
        AsyncCompletionBridge::new(BridgeConfig::default()).unwrap(),
    );

    let error = storage
        .read_page(
            page.get() as usize,
            &IOContext::default(),
            Completion::new_read(destination.clone(), |_| None),
        )
        .unwrap()
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        LimboError::CompletionError(CompletionError::IOError(ErrorKind::InvalidData, _))
    ));
    assert_eq!(destination.as_slice(), untouched);
    assert!(resolver.cache().read_page(page).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_truncated_remote_range_is_reported_as_corruption() {
    let fixture = Fixture::publish("lazy-truncated-range").await;
    let database = fixture.open().await.unwrap();
    fixture.store.reject_ranges();
    let connection = database.connect().unwrap();
    let mut statement = connection
        .prepare("SELECT value FROM items WHERE id = 173")
        .unwrap();

    assert!(matches!(
        database.step(&mut statement).await,
        Err(ReaderError::Completion {
            kind: ReaderFailureKind::Corruption,
            ..
        })
    ));
}

#[tokio::test]
async fn lazy_cache_reopens_verified_pages_and_rejects_unjournaled_or_corrupt_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let database_id = DatabaseId::parse("lazy-cache-validity").unwrap();
    let generation = Generation::parse(GENERATION).unwrap();
    let manifest_hash = Sha256Hash::digest(b"manifest-a");
    let identity =
        CacheIdentity::new(database_id.clone(), generation, manifest_hash, 512, 3).unwrap();
    let page_one = PageNumber::new(1).unwrap();
    let page_two = PageNumber::new(2).unwrap();
    let page_three = PageNumber::new(3).unwrap();
    let expected = Bytes::from(vec![0x41; 512]);
    let local_winner = Bytes::from(vec![0x42; 512]);

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    cache.write_page(page_one, expected.clone()).await.unwrap();
    cache
        .write_page(page_two, local_winner.clone())
        .await
        .unwrap();
    assert_eq!(
        cache
            .store_if_missing(page_two, Bytes::from(vec![0x99; 512]))
            .await
            .unwrap()
            .into_bytes()
            .unwrap(),
        local_winner
    );
    let base_path = cache.base_path().to_owned();
    drop(cache);

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    assert_eq!(cache.read_page(page_one).await.unwrap(), Some(expected));
    assert_eq!(cache.read_page(page_two).await.unwrap(), Some(local_winner));
    drop(cache);

    let mut base = std::fs::OpenOptions::new()
        .write(true)
        .open(&base_path)
        .unwrap();
    base.seek(SeekFrom::Start(0)).unwrap();
    base.write_all(&[0xff]).unwrap();
    base.seek(SeekFrom::Start(1024)).unwrap();
    base.write_all(&[0x52; 512]).unwrap();
    base.sync_data().unwrap();
    drop(base);

    let cache = ManifestCache::open(directory.path(), identity)
        .await
        .unwrap();
    assert!(cache.read_page(page_one).await.unwrap().is_none());
    assert!(cache.read_page(page_three).await.unwrap().is_none());
    drop(cache);

    let other_view = ManifestCache::open(
        directory.path(),
        CacheIdentity::new(
            database_id,
            generation,
            Sha256Hash::digest(b"manifest-b"),
            512,
            3,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert_ne!(other_view.base_path(), base_path);
    assert!(other_view.read_page(page_one).await.unwrap().is_none());
}

#[tokio::test]
async fn lazy_cache_never_rehydrates_a_corrupt_locally_overwritten_page() {
    let directory = tempfile::tempdir().unwrap();
    let identity = CacheIdentity::new(
        DatabaseId::parse("lazy-cache-local-provenance").unwrap(),
        Generation::parse(GENERATION).unwrap(),
        Sha256Hash::digest(b"local-provenance-manifest"),
        512,
        2,
    )
    .unwrap();
    let remote_page = PageNumber::new(1).unwrap();
    let local_page = PageNumber::new(2).unwrap();
    let remote_bytes = Bytes::from(vec![0x31; 512]);

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    cache
        .store_if_missing(remote_page, remote_bytes.clone())
        .await
        .unwrap();
    cache
        .store_if_missing(local_page, remote_bytes.clone())
        .await
        .unwrap();
    cache
        .write_page(local_page, Bytes::from(vec![0x4c; 512]))
        .await
        .unwrap();
    let base_path = cache.base_path().to_owned();
    drop(cache);

    let mut base = std::fs::OpenOptions::new()
        .write(true)
        .open(base_path)
        .unwrap();
    base.seek(SeekFrom::Start(0)).unwrap();
    base.write_all(&[0xff]).unwrap();
    base.seek(SeekFrom::Start(512)).unwrap();
    base.write_all(&[0xff]).unwrap();
    base.sync_data().unwrap();
    drop(base);

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    assert_eq!(
        cache.lookup_page(remote_page).await.unwrap(),
        CacheLookup::RemoteMiss
    );
    assert_eq!(
        cache.lookup_page(local_page).await.unwrap(),
        CacheLookup::LocalOnlyMiss
    );
    assert_eq!(
        cache
            .store_if_missing(local_page, remote_bytes)
            .await
            .unwrap(),
        StoreIfMissing::Ineligible
    );
    drop(cache);

    let cache = ManifestCache::open(directory.path(), identity)
        .await
        .unwrap();
    assert_eq!(
        cache.lookup_page(local_page).await.unwrap(),
        CacheLookup::LocalOnlyMiss
    );
}

#[tokio::test]
async fn lazy_cache_preserves_shrink_and_remote_cutoff_across_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let identity = CacheIdentity::new(
        DatabaseId::parse("lazy-cache-shrink").unwrap(),
        Generation::parse(GENERATION).unwrap(),
        Sha256Hash::digest(b"shrink-manifest"),
        512,
        4,
    )
    .unwrap();
    let removed_page = PageNumber::new(3).unwrap();

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    cache.truncate(2 * 512).await.unwrap();
    let base_path = cache.base_path().to_owned();
    drop(cache);

    let base = std::fs::OpenOptions::new()
        .write(true)
        .open(&base_path)
        .unwrap();
    base.set_len(4 * 512).unwrap();
    base.sync_data().unwrap();
    drop(base);

    let cache = ManifestCache::open(directory.path(), identity)
        .await
        .unwrap();
    assert_eq!(cache.page_count(), 2);
    assert_eq!(cache.size_bytes(), 2 * 512);
    assert_eq!(std::fs::metadata(base_path).unwrap().len(), 2 * 512);
    assert_eq!(
        cache.lookup_page(removed_page).await.unwrap(),
        CacheLookup::LocalOnlyMiss
    );
    assert_eq!(
        cache
            .store_if_missing(removed_page, Bytes::from(vec![0x73; 512]))
            .await
            .unwrap(),
        StoreIfMissing::Ineligible
    );
    assert_eq!(cache.page_count(), 2);
    assert_eq!(std::fs::metadata(cache.base_path()).unwrap().len(), 2 * 512);
}

#[tokio::test]
async fn lazy_cache_recovers_a_short_base_without_turning_corruption_into_eof() {
    let directory = tempfile::tempdir().unwrap();
    let identity = CacheIdentity::new(
        DatabaseId::parse("lazy-cache-short-base").unwrap(),
        Generation::parse(GENERATION).unwrap(),
        Sha256Hash::digest(b"short-base-manifest"),
        512,
        4,
    )
    .unwrap();
    let page_four = PageNumber::new(4).unwrap();

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    cache
        .write_page(page_four, Bytes::from(vec![0x44; 512]))
        .await
        .unwrap();
    let base_path = cache.base_path().to_owned();
    drop(cache);

    let base = std::fs::OpenOptions::new()
        .write(true)
        .open(&base_path)
        .unwrap();
    base.set_len(2 * 512).unwrap();
    base.sync_data().unwrap();
    drop(base);

    let cache = ManifestCache::open(directory.path(), identity)
        .await
        .unwrap();
    assert_eq!(cache.page_count(), 4);
    assert_eq!(cache.remote_page_limit(), 4);
    assert_eq!(cache.size_bytes(), 4 * 512);
    assert_eq!(std::fs::metadata(base_path).unwrap().len(), 4 * 512);
    assert_eq!(
        cache.lookup_page(page_four).await.unwrap(),
        CacheLookup::LocalOnlyMiss
    );
}

#[tokio::test]
async fn lazy_cache_missing_validity_journal_fails_closed() {
    let directory = tempfile::tempdir().unwrap();
    let identity = CacheIdentity::new(
        DatabaseId::parse("lazy-cache-missing-validity").unwrap(),
        Generation::parse(GENERATION).unwrap(),
        Sha256Hash::digest(b"missing-validity-manifest"),
        512,
        4,
    )
    .unwrap();
    let local_page = PageNumber::new(3).unwrap();

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    cache.truncate(2 * 512).await.unwrap();
    cache
        .write_page(local_page, Bytes::from(vec![0x6c; 512]))
        .await
        .unwrap();
    let validity_path = cache.paths().validity().to_owned();
    drop(cache);
    std::fs::remove_file(validity_path).unwrap();

    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    assert_eq!(cache.remote_page_limit(), 0);
    assert_eq!(
        cache.lookup_page(local_page).await.unwrap(),
        CacheLookup::LocalOnlyMiss
    );
    assert_eq!(
        cache
            .store_if_missing(local_page, Bytes::from(vec![0x72; 512]))
            .await
            .unwrap(),
        StoreIfMissing::Ineligible
    );
    drop(cache);

    let cache = ManifestCache::open(directory.path(), identity)
        .await
        .unwrap();
    assert_eq!(cache.remote_page_limit(), 0);
}

#[tokio::test]
async fn lazy_cache_rejects_a_delayed_remote_miss_after_truncate() {
    let directory = tempfile::tempdir().unwrap();
    let identity = CacheIdentity::new(
        DatabaseId::parse("lazy-cache-stale-miss").unwrap(),
        Generation::parse(GENERATION).unwrap(),
        Sha256Hash::digest(b"stale-miss-manifest"),
        512,
        3,
    )
    .unwrap();
    let cache = ManifestCache::open(directory.path(), identity.clone())
        .await
        .unwrap();
    let stale_page = PageNumber::new(3).unwrap();
    assert_eq!(
        cache.lookup_page(stale_page).await.unwrap(),
        CacheLookup::RemoteMiss
    );

    let delayed_cache = cache.clone();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let delayed_store = tokio::spawn(async move {
        release_rx.await.unwrap();
        delayed_cache
            .store_if_missing(stale_page, Bytes::from(vec![0x53; 512]))
            .await
            .unwrap()
    });

    cache.truncate(512).await.unwrap();
    release_tx.send(()).unwrap();
    assert_eq!(delayed_store.await.unwrap(), StoreIfMissing::Ineligible);
    assert_eq!(cache.page_count(), 1);
    assert_eq!(std::fs::metadata(cache.base_path()).unwrap().len(), 512);
    assert_eq!(
        cache.lookup_page(stale_page).await.unwrap(),
        CacheLookup::LocalOnlyMiss
    );

    let local_bytes = Bytes::from(vec![0x4c; 512]);
    cache
        .write_page(stale_page, local_bytes.clone())
        .await
        .unwrap();
    assert_eq!(cache.page_count(), 3);
    assert_eq!(cache.remote_page_limit(), 1);
    assert_eq!(
        cache.lookup_page(stale_page).await.unwrap(),
        CacheLookup::Hit(local_bytes.clone())
    );
    drop(cache);

    let cache = ManifestCache::open(directory.path(), identity)
        .await
        .unwrap();
    assert_eq!(cache.page_count(), 3);
    assert_eq!(cache.remote_page_limit(), 1);
    assert_eq!(
        cache.lookup_page(stale_page).await.unwrap(),
        CacheLookup::Hit(local_bytes)
    );
}

#[tokio::test]
async fn lazy_resolver_uses_newest_delta_then_falls_back_to_base() {
    let directory = tempfile::tempdir().unwrap();
    let database_id = DatabaseId::parse("lazy-delta-order").unwrap();
    let generation = Generation::parse(GENERATION).unwrap();
    let page_size = 512_u32;
    let mut page_one = vec![0; page_size as usize];
    page_one[..16].copy_from_slice(b"SQLite format 3\0");
    page_one[16..18].copy_from_slice(&(page_size as u16).to_be_bytes());
    let base_page_two = vec![0x12; page_size as usize];
    let base_page_three = vec![0x13; page_size as usize];
    let base = encode_pack_v1(PackV1Params {
        database_id: database_id.clone(),
        generation,
        kind: PackKindV1::Base,
        page_size,
        commits: vec![PackCommitV1::new(
            CommitSeq::new(1),
            3,
            vec![
                PackPageV1::snapshot(1, page_one).unwrap(),
                PackPageV1::snapshot(2, base_page_two).unwrap(),
                PackPageV1::snapshot(3, base_page_three.clone()).unwrap(),
            ],
        )
        .unwrap()],
        options: PackOptionsV1::default(),
    })
    .unwrap();
    let older_page_two = vec![0x22; page_size as usize];
    let older = encode_pack_v1(PackV1Params {
        database_id: database_id.clone(),
        generation,
        kind: PackKindV1::Delta,
        page_size,
        commits: vec![PackCommitV1::new(
            CommitSeq::new(2),
            3,
            vec![PackPageV1::new(4, 2, older_page_two).unwrap()],
        )
        .unwrap()],
        options: PackOptionsV1::default(),
    })
    .unwrap();
    let newest_page_two = vec![0x32; page_size as usize];
    let newest = encode_pack_v1(PackV1Params {
        database_id: database_id.clone(),
        generation,
        kind: PackKindV1::Delta,
        page_size,
        commits: vec![PackCommitV1::new(
            CommitSeq::new(3),
            3,
            vec![PackPageV1::new(5, 2, newest_page_two.clone()).unwrap()],
        )
        .unwrap()],
        options: PackOptionsV1::default(),
    })
    .unwrap();
    let manifest = ManifestV1::new(ManifestV1Params {
        database_id: database_id.clone(),
        generation,
        revision: Revision::new(1),
        commit_seq: CommitSeq::new(3),
        page_size,
        database_size_pages: 3,
        base_pack: base.pack_ref().unwrap(),
        delta_packs: vec![newest.pack_ref().unwrap(), older.pack_ref().unwrap()],
        page_one: base.page_one_locator().unwrap(),
    })
    .unwrap();
    let head = HeadV1::for_manifest(&manifest).unwrap();
    let store = MemoryRemoteStore::new();
    for pack in [&base, &older, &newest] {
        store
            .create(
                pack.pack_ref().unwrap().object_key(),
                Bytes::copy_from_slice(pack.bytes()).into(),
            )
            .await
            .unwrap();
    }
    store
        .create(
            head.manifest_key(),
            Bytes::from(manifest.encode().unwrap().into_parts().0).into(),
        )
        .await
        .unwrap();
    store
        .create(
            &ObjectKey::head(&database_id),
            Bytes::from(head.encode().unwrap().into_parts().0).into(),
        )
        .await
        .unwrap();
    let recording = RecordingStore::new(store);
    let resolver = celld_turso_stream::reader::PageResolver::pin(
        Arc::new(recording.clone()),
        &ReaderRequest::new(database_id, generation, directory.path().join("cache")),
    )
    .await
    .unwrap();

    assert_eq!(
        resolver
            .read_page(PageNumber::new(2).unwrap())
            .await
            .unwrap()
            .unwrap(),
        newest_page_two
    );
    let warm_operations = recording.operations();
    resolver
        .read_page(PageNumber::new(2).unwrap())
        .await
        .unwrap();
    assert_eq!(recording.operations(), warm_operations);
    assert_eq!(
        resolver
            .read_page(PageNumber::new(3).unwrap())
            .await
            .unwrap()
            .unwrap(),
        base_page_three
    );
}

#[tokio::test]
async fn lazy_truncation_barriers_prevent_pre_shrink_pages_from_reappearing() {
    for (name, split_delta_packs) in [
        ("lazy-truncate-one-pack", false),
        ("lazy-truncate-split-packs", true),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (database_id, generation, manifest, packs) =
            truncation_history(name, split_delta_packs);
        let store = publish_encoded_view(&database_id, &manifest, &packs).await;
        let request = ReaderRequest::new(
            database_id.clone(),
            generation,
            directory.path().join("cache"),
        );
        let resolver =
            celld_turso_stream::reader::PageResolver::pin(Arc::new(store.clone()), &request)
                .await
                .unwrap();

        assert!(matches!(
            resolver.read_page(PageNumber::new(2).unwrap()).await,
            Err(ReaderError::MissingPage { page_number: 2 })
        ));
        assert_eq!(
            resolver
                .read_page(PageNumber::new(3).unwrap())
                .await
                .unwrap()
                .unwrap(),
            Bytes::from(vec![0x53; 512])
        );

        let plan = load_restore_plan(&store, &RestoreRequestV1::new(database_id, generation))
            .await
            .unwrap();
        let destination = directory.path().join("restored.db");
        assert!(matches!(
            restore_snapshot(&store, &plan, &destination).await,
            Err(SnapshotError::MissingPage { page_number: 2 })
        ));
        assert!(!destination.exists());
    }
}
