use std::sync::Arc;

use turso_core::{
    CheckpointMode, CheckpointResult, Connection, Database, DatabaseOpts, DatabaseStorage,
    IOResult, OpenDbAsyncState, OpenFlags, PlatformIO, Statement, StepResult, IO,
};

use crate::remote::RemoteStore;

use super::{
    AsyncCompletionBridge, BridgeConfig, LazyDatabaseStorage, PageResolver, ReaderError,
    ReaderRequest,
};

/// Turso flags and bridge policy for one lazy open.
#[derive(Debug, Clone)]
pub struct LazyOpenOptions {
    reader: ReaderRequest,
    bridge: BridgeConfig,
    flags: OpenFlags,
    database: DatabaseOpts,
}

impl LazyOpenOptions {
    /// Opens a writable local cache over a pinned remote view.
    pub fn new(reader: ReaderRequest) -> Self {
        let bridge = BridgeConfig::new(8, reader.remote_timeout());
        Self {
            reader,
            bridge,
            flags: OpenFlags::Create,
            database: DatabaseOpts::new(),
        }
    }

    /// Overrides bridge capacity and completion deadlines.
    pub const fn with_bridge(mut self, bridge: BridgeConfig) -> Self {
        self.bridge = bridge;
        self
    }

    /// Overrides Turso's database open flags.
    pub const fn with_flags(mut self, flags: OpenFlags) -> Self {
        self.flags = flags;
        self
    }

    /// Overrides Turso database feature options.
    pub const fn with_database_options(mut self, database: DatabaseOpts) -> Self {
        self.database = database;
        self
    }

    /// Returns the pinned-reader request.
    pub const fn reader(&self) -> &ReaderRequest {
        &self.reader
    }
}

/// An opened Turso database plus the async driver for its lazy storage.
pub struct LazyDatabase {
    database: Arc<Database>,
    storage: Arc<LazyDatabaseStorage>,
    io: Arc<dyn IO>,
    checkpoints: Arc<crate::blocking::TaskTracker>,
}

impl std::fmt::Debug for LazyDatabase {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LazyDatabase")
            .field("view", self.storage.resolver().view())
            .finish_non_exhaustive()
    }
}

impl LazyDatabase {
    /// Creates a connection with WAL auto-actions disabled.
    pub fn connect(&self) -> turso_core::Result<Arc<Connection>> {
        let connection = self.database.connect()?;
        connection.wal_auto_actions_disable();
        Ok(connection)
    }

    /// Returns the concrete lazy storage for metrics and focused tests.
    pub fn storage(&self) -> &Arc<LazyDatabaseStorage> {
        &self.storage
    }

    /// Advances a statement through asynchronous I/O until it yields a result.
    pub async fn step(&self, statement: &mut Statement) -> Result<StepResult, ReaderError> {
        loop {
            match statement.step().map_err(ReaderError::from_turso)? {
                StepResult::IO => {
                    let completions = statement
                        .take_io_completions()
                        .ok_or(ReaderError::MissingCompletion)?;
                    self.storage
                        .bridge()
                        .drive(self.io.as_ref(), completions)
                        .await
                        .map_err(ReaderError::from_turso)?;
                }
                StepResult::Yield => {
                    self.io.step().map_err(ReaderError::from_turso)?;
                    tokio::task::yield_now().await;
                }
                result => return Ok(result),
            }
        }
    }

    /// Runs Turso's synchronous checkpoint driver without blocking a runtime worker.
    ///
    /// Once polled, this work cannot be cancelled by dropping the returned future.
    /// It retains the connection and cache until completion; use
    /// [`Self::wait_for_checkpoints`] before requiring cache quiescence.
    pub async fn checkpoint(
        &self,
        connection: &Arc<Connection>,
        mode: CheckpointMode,
    ) -> Result<CheckpointResult, ReaderError> {
        let connection = connection.clone();
        self.checkpoints
            .spawn(move || connection.checkpoint(mode))
            .await
            .map_err(|source| ReaderError::BlockingTask {
                operation: "checkpoint",
                source,
            })?
            .map_err(ReaderError::from_turso)
    }

    /// Waits for submitted checkpoints and their completion-bridge cleanup.
    /// Callers must stop submitting checkpoints first when they need a stable
    /// quiescence barrier.
    pub async fn wait_for_checkpoints(&self) {
        self.checkpoints.wait_idle().await;
        self.storage.bridge().wait_idle().await;
    }
}

/// Opens with Turso's platform I/O for the local WAL and cache sidecars.
pub async fn open_lazy_database(
    store: Arc<dyn RemoteStore>,
    options: LazyOpenOptions,
) -> Result<LazyDatabase, ReaderError> {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new()?);
    open_lazy_database_with_io(store, options, io).await
}

/// Opens with an injected I/O implementation for deterministic tests and hosts.
pub async fn open_lazy_database_with_io(
    store: Arc<dyn RemoteStore>,
    options: LazyOpenOptions,
    io: Arc<dyn IO>,
) -> Result<LazyDatabase, ReaderError> {
    let resolver = PageResolver::pin(store, &options.reader).await?;
    let path = resolver.cache().base_path();
    let path = path
        .to_str()
        .ok_or_else(|| ReaderError::NonUtf8CachePath {
            path: path.to_path_buf(),
        })?
        .to_owned();
    let bridge = AsyncCompletionBridge::new(options.bridge)?;
    let storage = Arc::new(LazyDatabaseStorage::new(resolver, bridge));
    let erased_storage: Arc<dyn DatabaseStorage> = storage.clone();
    let mut state = OpenDbAsyncState::new();

    let database = loop {
        match Database::open_with_flags_async(
            &mut state,
            io.clone(),
            &path,
            erased_storage.clone(),
            options.flags,
            options.database,
            None,
            None,
        )
        .map_err(ReaderError::from_turso)?
        {
            IOResult::Done(database) => break database,
            IOResult::IO(completions) => {
                let explicit_yield = completions.is_explicit_yield();
                storage
                    .bridge()
                    .drive(io.as_ref(), completions)
                    .await
                    .map_err(ReaderError::from_turso)?;
                if explicit_yield {
                    tokio::task::yield_now().await;
                }
            }
        }
    };

    Ok(LazyDatabase {
        database,
        storage,
        io,
        checkpoints: Arc::new(crate::blocking::TaskTracker::default()),
    })
}
