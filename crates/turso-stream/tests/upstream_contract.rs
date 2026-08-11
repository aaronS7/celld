use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Barrier,
};

use celld_turso_stream::{
    ensure_v1_supported, CompatibilityError, DatabaseMode, PageTransform, TursoWalSource,
    WalFrameMetadata, WalPosition, WalSource, WalSourceError, WAL_FRAME_HEADER_SIZE,
};
use turso_core::{
    io::FileSyncType, storage::database::DatabaseFile, Buffer, CheckpointMode, Completion,
    CompletionError, Database, DatabaseOpts, DatabaseStorage, IOContext, IOResult, MemoryIO,
    OpenDbAsyncState, OpenFlags, IO,
};

const DATABASE_PATH: &str = ":memory:-turso-stream-contract";
const MAX_OPEN_STEPS: usize = 256;

struct ProbeStorage {
    inner: DatabaseFile,
    calls: AtomicUsize,
}

impl ProbeStorage {
    fn new(inner: DatabaseFile) -> Self {
        Self {
            inner,
            calls: AtomicUsize::new(0),
        }
    }

    fn record_call(&self) {
        self.calls.fetch_add(1, Ordering::Relaxed);
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

impl DatabaseStorage for ProbeStorage {
    fn read_header(&self, completion: Completion) -> turso_core::Result<Completion> {
        self.record_call();
        self.inner.read_header(completion)
    }

    fn read_page(
        &self,
        page_index: usize,
        io_context: &IOContext,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        self.record_call();
        self.inner.read_page(page_index, io_context, completion)
    }

    fn write_page(
        &self,
        page_index: usize,
        buffer: Arc<Buffer>,
        io_context: &IOContext,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        self.record_call();
        self.inner
            .write_page(page_index, buffer, io_context, completion)
    }

    fn write_pages(
        &self,
        first_page_index: usize,
        page_size: usize,
        buffers: Vec<Arc<Buffer>>,
        io_context: &IOContext,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        self.record_call();
        self.inner
            .write_pages(first_page_index, page_size, buffers, io_context, completion)
    }

    fn sync(
        &self,
        completion: Completion,
        sync_type: FileSyncType,
    ) -> turso_core::Result<Completion> {
        self.record_call();
        self.inner.sync(completion, sync_type)
    }

    fn size(&self) -> turso_core::Result<u64> {
        self.record_call();
        self.inner.size()
    }

    fn truncate(&self, length: usize, completion: Completion) -> turso_core::Result<Completion> {
        self.record_call();
        self.inner.truncate(length, completion)
    }
}

fn open_custom_database() -> turso_core::Result<(Arc<ProbeStorage>, Arc<Database>)> {
    let io = Arc::new(MemoryIO::new());
    let file = io.open_file(DATABASE_PATH, OpenFlags::Create, false)?;
    let storage = Arc::new(ProbeStorage::new(DatabaseFile::new(file)));
    let io_erased: Arc<dyn IO> = io;
    let storage_erased: Arc<dyn DatabaseStorage> = storage.clone();
    let mut state = OpenDbAsyncState::new();

    for _ in 0..MAX_OPEN_STEPS {
        match Database::open_with_flags_async(
            &mut state,
            io_erased.clone(),
            DATABASE_PATH,
            storage_erased.clone(),
            OpenFlags::Create,
            DatabaseOpts::new(),
            None,
            None,
        )? {
            IOResult::Done(database) => return Ok((storage, database)),
            IOResult::IO(completions) => completions.wait(io_erased.as_ref())?,
        }
    }

    Err(turso_core::LimboError::InternalError(format!(
        "custom database open did not finish within {MAX_OPEN_STEPS} steps"
    )))
}

#[test]
fn custom_storage_opens_and_serves_a_tiny_database() -> turso_core::Result<()> {
    let (storage, database) = open_custom_database()?;
    let connection = database.connect()?;

    connection.execute("CREATE TABLE contract_probe (id INTEGER PRIMARY KEY)")?;

    assert!(storage.call_count() > 0);
    Ok(())
}

#[test]
fn raw_wal_contract_recognizes_commit_and_supports_bounded_checkpoints() -> turso_core::Result<()> {
    let (_, database) = open_custom_database()?;
    let connection = database.connect()?;
    let source = TursoWalSource::new(connection.clone());

    assert!(connection.wal_auto_actions().is_empty());
    connection.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, value TEXT)")?;
    let before = source.position().map_err(wal_source_error)?;
    let payload_size = connection.get_page_size().get() as usize * 4;
    connection.execute(format!(
        "BEGIN; INSERT INTO events VALUES (1, randomblob({payload_size})); COMMIT;"
    ))?;

    let position = source.position().map_err(wal_source_error)?;
    assert!(position.max_frame > before.max_frame + 1);

    assert_eq!(
        source.frame_size(),
        WAL_FRAME_HEADER_SIZE + connection.get_page_size().get() as usize
    );
    let mut frame = vec![0; source.frame_size()];
    let mut commit_frames = Vec::new();
    let mut non_commit_frames = 0;
    for frame_number in before.max_frame + 1..=position.max_frame {
        let metadata = source
            .read_frame(frame_number, &mut frame)
            .map_err(wal_source_error)?;
        if metadata.is_commit_frame() {
            commit_frames.push(frame_number);
        } else {
            non_commit_frames += 1;
            assert!(metadata.committed_database_size_pages.is_none());
        }
    }
    assert!(non_commit_frames > 0);
    assert_eq!(commit_frames, [position.max_frame]);

    let upstream_info = connection.wal_get_frame(position.max_frame, &mut frame)?;
    assert!(upstream_info.is_commit_frame());

    let metadata = source
        .read_frame(position.max_frame, &mut frame)
        .map_err(wal_source_error)?;
    assert!(metadata.is_commit_frame());
    assert!(metadata.committed_database_size_pages.is_some());

    let _ = connection.checkpoint(CheckpointMode::Passive {
        upper_bound_inclusive: Some(position.max_frame),
    })?;
    let _ = connection.checkpoint(CheckpointMode::Truncate {
        upper_bound_inclusive: Some(position.max_frame),
    })?;

    Ok(())
}

#[test]
fn wal_source_rejects_invalid_frame_inputs_before_calling_upstream() -> turso_core::Result<()> {
    let (_, database) = open_custom_database()?;
    let connection = database.connect()?;
    let source = TursoWalSource::new(connection.clone());
    connection.execute("CREATE TABLE frame_validation (id INTEGER PRIMARY KEY)")?;

    let expected = source.frame_size();
    let mut exact = vec![0; expected];
    assert!(matches!(
        source.read_frame(0, &mut exact),
        Err(WalSourceError::InvalidFrameNumber { frame_number: 0 })
    ));

    for actual in [0, WAL_FRAME_HEADER_SIZE - 1, expected - 1, expected + 1] {
        let mut invalid = vec![0; actual];
        assert!(matches!(
            source.read_frame(1, &mut invalid),
            Err(WalSourceError::InvalidFrameBufferSize {
                expected: reported,
                actual: observed,
            }) if reported == expected && observed == actual
        ));
    }

    let unavailable = source.position().map_err(wal_source_error)?.max_frame + 1;
    assert!(matches!(
        source.read_frame(unavailable, &mut exact),
        Err(WalSourceError::FrameUnavailable {
            frame_number,
            max_frame,
        }) if frame_number == unavailable && max_frame + 1 == unavailable
    ));
    assert!(matches!(
        source.read_frame(u64::MAX, &mut exact),
        Err(WalSourceError::FrameUnavailable {
            frame_number: u64::MAX,
            ..
        })
    ));

    Ok(())
}

#[test]
fn wal_state_is_connection_local_until_an_observer_refreshes() -> turso_core::Result<()> {
    let (_, database) = open_custom_database()?;
    let writer = database.connect()?;
    writer.wal_auto_actions_disable();
    writer.execute("CREATE TABLE observer_refresh (id INTEGER PRIMARY KEY)")?;

    let observer = database.connect()?;
    let source = TursoWalSource::new(observer.clone());
    let before = source.position().map_err(wal_source_error)?;

    writer.execute("INSERT INTO observer_refresh VALUES (1)")?;
    let writer_position = writer.wal_state()?;
    assert!(writer_position.max_frame > before.max_frame);
    assert_eq!(source.position().map_err(wal_source_error)?, before);

    observer.execute("SELECT * FROM observer_refresh")?;
    assert_eq!(
        source.position().map_err(wal_source_error)?.max_frame,
        writer_position.max_frame
    );

    Ok(())
}

#[test]
fn stale_checkpoint_bound_preserves_newer_commits() -> turso_core::Result<()> {
    let (_, database) = open_custom_database()?;
    let connection = database.connect()?;
    let source = TursoWalSource::new(connection.clone());

    connection.execute("CREATE TABLE checkpoint_fence (id INTEGER PRIMARY KEY, value TEXT)")?;
    let bound = source.position().map_err(wal_source_error)?;
    connection.execute("INSERT INTO checkpoint_fence VALUES (1, 'newer')")?;
    let latest = source.position().map_err(wal_source_error)?;
    assert!(latest.max_frame > bound.max_frame);

    let passive = connection
        .checkpoint(CheckpointMode::Passive {
            upper_bound_inclusive: Some(bound.max_frame),
        })
        .map_err(|error| {
            turso_core::LimboError::InternalError(format!(
                "bounded passive checkpoint failed unexpectedly: {error}"
            ))
        })?;
    assert_eq!(passive.wal_max_frame, latest.max_frame);
    assert_eq!(passive.wal_total_backfilled, bound.max_frame);
    assert!(!passive.everything_backfilled());

    assert!(matches!(
        connection.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: Some(bound.max_frame),
        }),
        Err(turso_core::LimboError::Busy)
    ));
    assert_eq!(source.position().map_err(wal_source_error)?, latest);

    let mut frame = vec![0; source.frame_size()];
    assert!(source
        .read_frame(latest.max_frame, &mut frame)
        .map_err(wal_source_error)?
        .is_commit_frame());

    assert!(matches!(
        connection.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: Some(latest.max_frame),
        }),
        Err(turso_core::LimboError::Busy)
    ));

    let maintenance = database.connect()?;
    let maintenance_source = TursoWalSource::new(maintenance.clone());
    assert_eq!(
        maintenance_source.position().map_err(wal_source_error)?,
        latest
    );
    let _ = maintenance.checkpoint(CheckpointMode::Truncate {
        upper_bound_inclusive: Some(latest.max_frame),
    })?;
    let truncated = maintenance_source.position().map_err(wal_source_error)?;
    assert_eq!(truncated.max_frame, 0);
    assert_eq!(
        truncated.checkpoint_sequence,
        latest.checkpoint_sequence + 1
    );
    let stale_source = source.position().map_err(wal_source_error)?;
    assert_eq!(stale_source.max_frame, latest.max_frame);
    assert_eq!(
        stale_source.checkpoint_sequence,
        truncated.checkpoint_sequence
    );
    connection.execute("SELECT * FROM checkpoint_fence")?;
    assert_eq!(source.position().map_err(wal_source_error)?, truncated);

    Ok(())
}

fn wal_source_error(error: celld_turso_stream::WalSourceError) -> turso_core::LimboError {
    turso_core::LimboError::InternalError(error.to_string())
}

#[test]
fn public_value_constructors_support_external_wal_sources() {
    struct StubSource;

    impl WalSource for StubSource {
        fn frame_size(&self) -> usize {
            WAL_FRAME_HEADER_SIZE + 512
        }

        fn position(&self) -> Result<WalPosition, WalSourceError> {
            Ok(WalPosition::new(7, 11))
        }

        fn read_frame(
            &self,
            frame_number: u64,
            _frame: &mut [u8],
        ) -> Result<WalFrameMetadata, WalSourceError> {
            Ok(WalFrameMetadata::new(
                frame_number as u32,
                (frame_number == 11).then_some(3),
            ))
        }
    }

    let source = StubSource;
    assert_eq!(source.position().unwrap(), WalPosition::new(7, 11));
    let mut frame = vec![0; source.frame_size()];
    let metadata = source.read_frame(11, &mut frame).unwrap();
    assert_eq!(metadata, WalFrameMetadata::new(11, Some(3)));
    assert!(metadata.is_commit_frame());
}

#[test]
fn cloned_completion_runs_its_callback_exactly_once() {
    const RACERS: usize = 8;

    let callback_count = Arc::new(AtomicUsize::new(0));
    let callback_count_for_completion = callback_count.clone();
    let completion = Completion::new_read(Arc::new(Buffer::new_temporary(64)), move |_| {
        callback_count_for_completion.fetch_add(1, Ordering::SeqCst);
        None
    });
    assert!(!completion.finished());

    let barrier = Arc::new(Barrier::new(RACERS));
    let threads: Vec<_> = (0..RACERS)
        .map(|_| {
            let barrier = barrier.clone();
            let completion = completion.clone();
            std::thread::spawn(move || {
                barrier.wait();
                completion.complete(64);
            })
        })
        .collect();

    for thread in threads {
        thread.join().expect("completion worker should not panic");
    }

    assert!(completion.finished());
    assert!(completion.succeeded());
    assert_eq!(callback_count.load(Ordering::SeqCst), 1);
}

#[test]
fn completion_preserves_the_first_terminal_result() {
    let success_callbacks = Arc::new(AtomicUsize::new(0));
    let success_callbacks_for_completion = success_callbacks.clone();
    let success_first = Completion::new_write(move |_| {
        success_callbacks_for_completion.fetch_add(1, Ordering::SeqCst);
    });
    success_first.complete(1);
    success_first.error(CompletionError::Aborted);
    assert!(success_first.succeeded());
    assert_eq!(success_first.get_error(), None);
    assert_eq!(success_callbacks.load(Ordering::SeqCst), 1);

    let error_callbacks = Arc::new(AtomicUsize::new(0));
    let error_callbacks_for_completion = error_callbacks.clone();
    let error_first = Completion::new_write(move |_| {
        error_callbacks_for_completion.fetch_add(1, Ordering::SeqCst);
    });
    error_first.error(CompletionError::Aborted);
    error_first.complete(1);
    assert!(error_first.failed());
    assert_eq!(error_first.get_error(), Some(CompletionError::Aborted));
    assert_eq!(error_callbacks.load(Ordering::SeqCst), 1);
}

#[test]
fn mixed_completion_race_publishes_one_terminal_result() {
    const RACERS: usize = 8;

    let callback_count = Arc::new(AtomicUsize::new(0));
    let callback_count_for_completion = callback_count.clone();
    let completion = Completion::new_write(move |_| {
        callback_count_for_completion.fetch_add(1, Ordering::SeqCst);
    });
    let barrier = Arc::new(Barrier::new(RACERS));
    let threads: Vec<_> = (0..RACERS)
        .map(|index| {
            let barrier = barrier.clone();
            let completion = completion.clone();
            std::thread::spawn(move || {
                barrier.wait();
                if index % 2 == 0 {
                    completion.complete(index as i32);
                } else {
                    completion.error(CompletionError::Aborted);
                }
            })
        })
        .collect();

    for thread in threads {
        thread.join().expect("completion worker should not panic");
    }

    assert!(completion.finished());
    assert_ne!(completion.succeeded(), completion.failed());
    assert_eq!(callback_count.load(Ordering::SeqCst), 1);
}

#[test]
fn unsupported_modes_and_transforms_are_typed() {
    assert_eq!(
        ensure_v1_supported(DatabaseMode::Wal, PageTransform::None),
        Ok(())
    );
    for transform in [
        PageTransform::None,
        PageTransform::Encryption,
        PageTransform::Checksum,
    ] {
        assert_eq!(
            ensure_v1_supported(DatabaseMode::Mvcc, transform),
            Err(CompatibilityError::UnsupportedDatabaseMode {
                mode: DatabaseMode::Mvcc,
            })
        );
    }

    for transform in [PageTransform::Encryption, PageTransform::Checksum] {
        assert_eq!(
            ensure_v1_supported(DatabaseMode::Wal, transform),
            Err(CompatibilityError::UnsupportedPageTransform { transform })
        );
    }
}
