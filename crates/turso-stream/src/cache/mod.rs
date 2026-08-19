//! Manifest-scoped sparse page storage with durable validity records.

mod validity;

use std::{
    collections::BTreeSet,
    fs::{File, OpenOptions},
    io::{self},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex, MutexGuard,
    },
};

use bytes::Bytes;
use thiserror::Error;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::format::{
    validate_page_size, DatabaseId, FormatError, Generation, ManifestV1, Sha256Hash,
};
use validity::ValidityFile;

const PAGE_SHARDS: usize = 64;

/// Identity fields that scope one immutable manifest cache view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheIdentity {
    database_id: DatabaseId,
    generation: Generation,
    manifest_sha256: Sha256Hash,
    page_size: u32,
    initial_page_count: u32,
}

impl CacheIdentity {
    /// Creates a validated cache identity.
    pub fn new(
        database_id: DatabaseId,
        generation: Generation,
        manifest_sha256: Sha256Hash,
        page_size: u32,
        initial_page_count: u32,
    ) -> Result<Self> {
        validate_page_size(page_size)?;
        if initial_page_count == 0 {
            return Err(CacheError::InvalidInitialPageCount);
        }
        Ok(Self {
            database_id,
            generation,
            manifest_sha256,
            page_size,
            initial_page_count,
        })
    }

    /// Derives a cache identity from canonical manifest metadata.
    pub fn from_manifest(manifest: &ManifestV1) -> Result<Self> {
        Self::new(
            manifest.database_id().clone(),
            manifest.generation(),
            manifest.sha256()?,
            manifest.page_size(),
            manifest.database_size_pages(),
        )
    }

    /// Returns the database identity.
    pub fn database_id(&self) -> &DatabaseId {
        &self.database_id
    }

    /// Returns the immutable database generation.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Returns the canonical manifest hash.
    pub const fn manifest_sha256(&self) -> Sha256Hash {
        self.manifest_sha256
    }

    /// Returns the SQLite page size.
    pub const fn page_size(&self) -> u32 {
        self.page_size
    }

    /// Returns the manifest's initial database size in pages.
    pub const fn initial_page_count(&self) -> u32 {
        self.initial_page_count
    }
}

/// A validated, one-based SQLite page number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageNumber(NonZeroU32);

impl PageNumber {
    /// Creates a page number, rejecting page zero.
    pub fn new(value: u32) -> Result<Self> {
        NonZeroU32::new(value)
            .map(Self)
            .ok_or(CacheError::InvalidPageNumber { value: 0 })
    }

    /// Returns the one-based integer value.
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl TryFrom<usize> for PageNumber {
    type Error = CacheError;

    fn try_from(value: usize) -> Result<Self> {
        let page = u32::try_from(value).map_err(|_| CacheError::InvalidPageNumber {
            value: u64::try_from(value).unwrap_or(u64::MAX),
        })?;
        Self::new(page)
    }
}

impl From<PageNumber> for u32 {
    fn from(value: PageNumber) -> Self {
        value.get()
    }
}

/// One page in an unconditional local write batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedPage {
    number: PageNumber,
    bytes: Bytes,
}

/// Result of looking up a page in the local cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheLookup {
    /// A verified local page is available.
    Hit(Bytes),
    /// The page is eligible to be hydrated from the pinned remote manifest.
    RemoteMiss,
    /// Only a later local write may create this page.
    LocalOnlyMiss,
}

impl CachedPage {
    /// Creates a page write.
    pub fn new(number: PageNumber, bytes: Bytes) -> Self {
        Self { number, bytes }
    }

    /// Returns the page number.
    pub const fn number(&self) -> PageNumber {
        self.number
    }

    /// Returns the page bytes.
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

/// Result of conditionally storing bytes fetched for a cache miss.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreIfMissing {
    /// The supplied bytes won and were stored durably.
    Stored(Bytes),
    /// A concurrent local or remote write won; these are its verified bytes.
    Existing(Bytes),
    /// A truncate made the remote bytes ineligible to populate the cache.
    Ineligible,
}

impl StoreIfMissing {
    /// Returns the bytes that currently win for the page, if any.
    pub fn bytes(&self) -> Option<&Bytes> {
        match self {
            Self::Stored(bytes) | Self::Existing(bytes) => Some(bytes),
            Self::Ineligible => None,
        }
    }

    /// Consumes the result into the winning bytes, if any.
    pub fn into_bytes(self) -> Option<Bytes> {
        match self {
            Self::Stored(bytes) | Self::Existing(bytes) => Some(bytes),
            Self::Ineligible => None,
        }
    }

    /// Reports whether the supplied bytes were stored.
    pub const fn was_stored(&self) -> bool {
        matches!(self, Self::Stored(_))
    }

    /// Reports whether a truncate rejected the remote bytes.
    pub const fn is_ineligible(&self) -> bool {
        matches!(self, Self::Ineligible)
    }
}

/// Paths belonging to one manifest-scoped cache view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachePaths {
    cache_root: PathBuf,
    view: PathBuf,
    lock: PathBuf,
    base: PathBuf,
    validity: PathBuf,
    indexes: PathBuf,
    chunks: PathBuf,
}

impl CachePaths {
    fn new(cache_root: PathBuf, identity: &CacheIdentity) -> Self {
        let view = cache_root
            .join(identity.database_id().as_str())
            .join(identity.generation().to_string())
            .join("views")
            .join(identity.manifest_sha256().to_string());
        Self {
            lock: view.join("view.lock"),
            base: view.join("base.db"),
            validity: view.join("pages.map"),
            indexes: view.join("indexes"),
            chunks: view.join("chunks"),
            cache_root,
            view,
        }
    }

    /// Returns the caller-provided cache root.
    pub fn cache_root(&self) -> &Path {
        &self.cache_root
    }

    /// Returns the manifest view directory.
    pub fn view(&self) -> &Path {
        &self.view
    }

    /// Returns the stable lifetime lock path for this view.
    pub fn lock(&self) -> &Path {
        &self.lock
    }

    /// Returns the sparse database path.
    pub fn base(&self) -> &Path {
        &self.base
    }

    /// Returns the durable validity journal path.
    pub fn validity(&self) -> &Path {
        &self.validity
    }

    /// Returns the verified pack-index directory.
    pub fn indexes(&self) -> &Path {
        &self.indexes
    }

    /// Returns the optional verified chunk directory.
    pub fn chunks(&self) -> &Path {
        &self.chunks
    }
}

/// Fail-closed cache errors.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CacheError {
    #[error(transparent)]
    Format(#[from] FormatError),
    #[error("the initial cache page count must be nonzero")]
    InvalidInitialPageCount,
    #[error("invalid one-based page number {value}")]
    InvalidPageNumber { value: u64 },
    #[error("page {page_number} has {actual} bytes; expected {expected}")]
    InvalidPageLength {
        page_number: u32,
        actual: usize,
        expected: usize,
    },
    #[error("page {page_number} occurs more than once in a write batch")]
    DuplicatePage { page_number: u32 },
    #[error("cache size {size_bytes} is not aligned to page size {page_size}")]
    UnalignedSize { size_bytes: u64, page_size: u32 },
    #[error("cache size {size_bytes} exceeds the u32 SQLite page-number limit")]
    CacheTooLarge { size_bytes: u64 },
    #[error("cache validity identity does not match the requested {field}")]
    IdentityMismatch { field: &'static str },
    #[error("remote hydration cannot overwrite locally authoritative page {page_number}")]
    RemoteHydrationOverLocal { page_number: u32 },
    #[error("unsupported cache validity version {version}")]
    UnsupportedValidityVersion { version: u32 },
    #[error("cache view is already open: {path}")]
    Busy { path: PathBuf },
    #[error("cache {resource} lock is poisoned")]
    LockPoisoned { resource: &'static str },
    #[error("cache {operation} failed for {path}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("cache {operation} blocking task failed: {source}")]
    BlockingTask {
        operation: &'static str,
        #[source]
        source: tokio::task::JoinError,
    },
}

/// Result type for cache operations.
pub type Result<T> = std::result::Result<T, CacheError>;

/// A cloneable handle to one pinned manifest's sparse local cache.
#[derive(Debug, Clone)]
pub struct ManifestCache {
    inner: Arc<Inner>,
}

impl ManifestCache {
    /// Opens or creates the manifest-scoped view below `cache_root`.
    ///
    /// The parent of `cache_root` must already exist and is the durability boundary.
    pub async fn open(cache_root: impl AsRef<Path>, identity: CacheIdentity) -> Result<Self> {
        let paths = CachePaths::new(cache_root.as_ref().to_owned(), &identity);
        let inner = run_blocking("open", move || Inner::open(paths, identity)).await?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Reads and verifies a valid page, collapsing both miss types to `None`.
    pub async fn read_page(&self, page_number: PageNumber) -> Result<Option<Bytes>> {
        Ok(match self.lookup_page(page_number).await? {
            CacheLookup::Hit(bytes) => Some(bytes),
            CacheLookup::RemoteMiss | CacheLookup::LocalOnlyMiss => None,
        })
    }

    /// Reads and verifies a page while preserving remote-hydration eligibility.
    pub async fn lookup_page(&self, page_number: PageNumber) -> Result<CacheLookup> {
        let guard = self.lock_page(page_number).await;
        let inner = Arc::clone(&self.inner);
        run_blocking("read page", move || {
            let _guard = guard;
            inner.lookup_page(page_number)
        })
        .await
    }

    /// Durably and unconditionally stores a local page.
    pub async fn write_page(&self, page_number: PageNumber, bytes: Bytes) -> Result<()> {
        self.write_pages(vec![CachedPage::new(page_number, bytes)])
            .await
    }

    /// Durably and unconditionally stores a local page batch.
    pub async fn write_pages(&self, mut pages: Vec<CachedPage>) -> Result<()> {
        self.validate_pages(&pages)?;
        if pages.is_empty() {
            return Ok(());
        }
        pages.sort_unstable_by_key(|page| page.number);
        let guards = self.lock_pages(pages.iter().map(|page| page.number)).await;
        let inner = Arc::clone(&self.inner);
        run_blocking("write pages", move || {
            let _guards = guards;
            inner.write_local_pages(&pages)
        })
        .await
    }

    /// Stores remote bytes only if no verified page won the same page shard.
    pub async fn store_if_missing(
        &self,
        page_number: PageNumber,
        bytes: Bytes,
    ) -> Result<StoreIfMissing> {
        self.validate_page(page_number, &bytes)?;
        let guard = self.lock_page(page_number).await;
        let inner = Arc::clone(&self.inner);
        run_blocking("store page if missing", move || {
            let _guard = guard;
            match inner.lookup_page(page_number)? {
                CacheLookup::Hit(existing) => Ok(StoreIfMissing::Existing(existing)),
                CacheLookup::LocalOnlyMiss => Ok(StoreIfMissing::Ineligible),
                CacheLookup::RemoteMiss => {
                    inner.write_remote_pages(&[CachedPage::new(page_number, bytes.clone())])?;
                    Ok(StoreIfMissing::Stored(bytes))
                }
            }
        })
        .await
    }

    /// Flushes data and validity state without blocking a Tokio worker.
    pub async fn sync(&self) -> Result<()> {
        let guards = self.lock_all_pages().await;
        let inner = Arc::clone(&self.inner);
        run_blocking("sync", move || {
            let _guards = guards;
            inner.sync()
        })
        .await
    }

    /// Changes the local database length; the length must be page aligned.
    pub async fn truncate(&self, new_size_bytes: u64) -> Result<()> {
        let page_size = u64::from(self.page_size());
        if !new_size_bytes.is_multiple_of(page_size) {
            return Err(CacheError::UnalignedSize {
                size_bytes: new_size_bytes,
                page_size: self.page_size(),
            });
        }
        let page_count =
            u32::try_from(new_size_bytes / page_size).map_err(|_| CacheError::CacheTooLarge {
                size_bytes: new_size_bytes,
            })?;
        let guards = self.lock_all_pages().await;
        let inner = Arc::clone(&self.inner);
        run_blocking("truncate", move || {
            let _guards = guards;
            inner.truncate(new_size_bytes, page_count)
        })
        .await
    }

    /// Returns the pinned cache identity.
    pub fn identity(&self) -> &CacheIdentity {
        &self.inner.identity
    }

    /// Returns the SQLite page size.
    pub fn page_size(&self) -> u32 {
        self.inner.identity.page_size()
    }

    /// Returns the authoritative logical database size in pages.
    pub fn page_count(&self) -> u32 {
        self.inner.page_count.load(Ordering::Acquire)
    }

    /// Returns the current local file size in bytes.
    pub fn size_bytes(&self) -> u64 {
        u64::from(self.page_count()) * u64::from(self.page_size())
    }

    /// Returns the highest page that may still be hydrated from remote storage.
    pub fn remote_page_limit(&self) -> u32 {
        self.inner.remote_page_limit.load(Ordering::Acquire)
    }

    /// Returns the sparse database path.
    pub fn base_path(&self) -> &Path {
        self.inner.paths.base()
    }

    /// Returns all paths belonging to this manifest view.
    pub fn paths(&self) -> &CachePaths {
        &self.inner.paths
    }

    fn validate_pages(&self, pages: &[CachedPage]) -> Result<()> {
        let mut seen = BTreeSet::new();
        for page in pages {
            self.validate_page(page.number, &page.bytes)?;
            if !seen.insert(page.number) {
                return Err(CacheError::DuplicatePage {
                    page_number: page.number.get(),
                });
            }
        }
        Ok(())
    }

    fn validate_page(&self, page_number: PageNumber, bytes: &[u8]) -> Result<()> {
        let expected = self.page_size() as usize;
        if bytes.len() != expected {
            return Err(CacheError::InvalidPageLength {
                page_number: page_number.get(),
                actual: bytes.len(),
                expected,
            });
        }
        Ok(())
    }

    async fn lock_page(&self, page_number: PageNumber) -> OwnedMutexGuard<()> {
        Arc::clone(&self.inner.shards[shard_index(page_number)])
            .lock_owned()
            .await
    }

    async fn lock_pages(
        &self,
        pages: impl Iterator<Item = PageNumber>,
    ) -> Vec<OwnedMutexGuard<()>> {
        let mut shards = pages.map(shard_index).collect::<Vec<_>>();
        shards.sort_unstable();
        shards.dedup();
        let mut guards = Vec::with_capacity(shards.len());
        for shard in shards {
            guards.push(Arc::clone(&self.inner.shards[shard]).lock_owned().await);
        }
        guards
    }

    async fn lock_all_pages(&self) -> Vec<OwnedMutexGuard<()>> {
        let mut guards = Vec::with_capacity(self.inner.shards.len());
        for shard in &self.inner.shards {
            guards.push(Arc::clone(shard).lock_owned().await);
        }
        guards
    }
}

#[derive(Debug)]
struct Inner {
    identity: CacheIdentity,
    paths: CachePaths,
    _view_lock: File,
    base: File,
    validity: Mutex<ValidityFile>,
    shards: Vec<Arc<AsyncMutex<()>>>,
    page_count: AtomicU32,
    remote_page_limit: AtomicU32,
}

impl Inner {
    fn open(paths: CachePaths, identity: CacheIdentity) -> Result<Self> {
        create_cache_directories(&paths)?;

        let (view_lock, _) = open_cache_file(&paths.lock, "view lock")?;
        if let Err(source) = view_lock.try_lock() {
            match source {
                std::fs::TryLockError::WouldBlock => {
                    return Err(CacheError::Busy {
                        path: paths.view.clone(),
                    });
                }
                std::fs::TryLockError::Error(source) => {
                    return Err(io_error("lock cache view", &paths.lock, source));
                }
            }
        }

        let (validity_file, _) = open_cache_file(&paths.validity, "validity journal")?;
        let existing_base = open_existing_base(&paths.base)?;
        let base_was_missing = existing_base.is_none();
        let size_bytes = match &existing_base {
            Some(base) => base
                .metadata()
                .map_err(|source| io_error("inspect sparse database", &paths.base, source))?
                .len(),
            None => 0,
        };
        let page_size = u64::from(identity.page_size());
        let aligned_size = size_bytes - size_bytes % page_size;
        let file_page_count = u32::try_from(aligned_size / page_size)
            .map_err(|_| CacheError::CacheTooLarge { size_bytes })?;
        let validity = ValidityFile::open(
            validity_file,
            paths.validity.clone(),
            &identity,
            file_page_count,
            base_was_missing,
        )?;
        let base_file = match existing_base {
            Some(base) => base,
            None => open_base(&paths.base)?.0,
        };
        let page_count = validity.logical_page_count();
        let remote_page_limit = validity.remote_page_limit();
        let logical_size = u64::from(page_count) * page_size;
        if logical_size != size_bytes {
            base_file
                .set_len(logical_size)
                .and_then(|()| base_file.sync_data())
                .map_err(|source| io_error("recover sparse database size", &paths.base, source))?;
        }
        sync_cache_directory(&paths.view)?;
        let shards = (0..PAGE_SHARDS)
            .map(|_| Arc::new(AsyncMutex::new(())))
            .collect();
        Ok(Self {
            identity,
            paths,
            _view_lock: view_lock,
            base: base_file,
            validity: Mutex::new(validity),
            shards,
            page_count: AtomicU32::new(page_count),
            remote_page_limit: AtomicU32::new(remote_page_limit),
        })
    }

    fn lookup_page(&self, page_number: PageNumber) -> Result<CacheLookup> {
        if let Some(bytes) = self.read_verified_page(page_number)? {
            return Ok(CacheLookup::Hit(bytes));
        }
        let page_number = page_number.get();
        if !self.validity()?.is_local(page_number)
            && page_number <= self.page_count.load(Ordering::Acquire)
            && page_number <= self.remote_page_limit.load(Ordering::Acquire)
        {
            Ok(CacheLookup::RemoteMiss)
        } else {
            Ok(CacheLookup::LocalOnlyMiss)
        }
    }

    fn read_verified_page(&self, page_number: PageNumber) -> Result<Option<Bytes>> {
        let expected = self.validity()?.get(page_number.get());
        let Some(expected) = expected else {
            return Ok(None);
        };

        let mut bytes = vec![0_u8; self.identity.page_size() as usize];
        match read_exact_at(&self.base, &mut bytes, self.page_offset(page_number)) {
            Ok(()) if Sha256Hash::digest(&bytes) == expected => Ok(Some(Bytes::from(bytes))),
            Ok(()) => {
                self.validity()?.invalidate(page_number.get())?;
                Ok(None)
            }
            Err(source) if source.kind() == io::ErrorKind::UnexpectedEof => {
                self.validity()?.invalidate(page_number.get())?;
                Ok(None)
            }
            Err(source) => Err(io_error("read sparse database", &self.paths.base, source)),
        }
    }

    fn write_local_pages(&self, pages: &[CachedPage]) -> Result<()> {
        self.write_pages(pages, PageOrigin::Local)
    }

    fn write_remote_pages(&self, pages: &[CachedPage]) -> Result<()> {
        {
            let validity = self.validity()?;
            if let Some(page) = pages
                .iter()
                .find(|page| validity.is_local(page.number.get()))
            {
                return Err(CacheError::RemoteHydrationOverLocal {
                    page_number: page.number.get(),
                });
            }
        }
        self.write_pages(pages, PageOrigin::Remote)
    }

    fn write_pages(&self, pages: &[CachedPage], origin: PageOrigin) -> Result<()> {
        let mut validity = Vec::with_capacity(pages.len());
        let mut largest_page = self.page_count.load(Ordering::Relaxed);
        for page in pages {
            write_all_at(&self.base, &page.bytes, self.page_offset(page.number))
                .map_err(|source| io_error("write sparse database", &self.paths.base, source))?;
            validity.push((page.number.get(), Sha256Hash::digest(&page.bytes)));
            largest_page = largest_page.max(page.number.get());
        }

        // Validity is committed only after every page byte is durable.
        self.base
            .sync_data()
            .map_err(|source| io_error("sync sparse database", &self.paths.base, source))?;
        match origin {
            PageOrigin::Local => self.validity()?.commit_local_pages(&validity)?,
            PageOrigin::Remote => self.validity()?.commit_remote_pages(&validity)?,
        }
        self.page_count.fetch_max(largest_page, Ordering::Release);
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        self.base
            .sync_data()
            .map_err(|source| io_error("sync sparse database", &self.paths.base, source))?;
        self.validity()?.sync()
    }

    fn truncate(&self, new_size_bytes: u64, page_count: u32) -> Result<()> {
        let previous_page_count = self.page_count.load(Ordering::Acquire);
        if page_count < previous_page_count {
            self.validity()?.truncate(page_count)?;
            self.remote_page_limit
                .fetch_min(page_count, Ordering::AcqRel);
            self.page_count.store(page_count, Ordering::Release);
            self.base
                .set_len(new_size_bytes)
                .and_then(|()| self.base.sync_data())
                .map_err(|source| io_error("truncate sparse database", &self.paths.base, source))?;
        } else {
            self.base
                .set_len(new_size_bytes)
                .and_then(|()| self.base.sync_data())
                .map_err(|source| io_error("truncate sparse database", &self.paths.base, source))?;
            self.validity()?.truncate(page_count)?;
            self.remote_page_limit
                .fetch_min(page_count, Ordering::AcqRel);
            self.page_count.store(page_count, Ordering::Release);
        }
        Ok(())
    }

    fn validity(&self) -> Result<MutexGuard<'_, ValidityFile>> {
        self.validity.lock().map_err(|_| CacheError::LockPoisoned {
            resource: "validity journal",
        })
    }

    fn page_offset(&self, page_number: PageNumber) -> u64 {
        u64::from(page_number.get() - 1) * u64::from(self.identity.page_size())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageOrigin {
    Local,
    Remote,
}

fn shard_index(page_number: PageNumber) -> usize {
    (page_number.get() as usize - 1) % PAGE_SHARDS
}

fn create_cache_directories(paths: &CachePaths) -> Result<()> {
    create_cache_directories_with(paths, sync_cache_directory)
}

fn create_cache_directories_with(
    paths: &CachePaths,
    mut sync_directory: impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    ensure_directory(&paths.cache_root, &mut sync_directory)?;
    let relative_view = paths
        .view
        .strip_prefix(&paths.cache_root)
        .expect("cache views are constructed below the cache root");
    let mut directory = paths.cache_root.clone();
    for component in relative_view.components() {
        directory.push(component);
        ensure_directory(&directory, &mut sync_directory)?;
    }
    ensure_directory(&paths.indexes, &mut sync_directory)?;
    ensure_directory(&paths.chunks, &mut sync_directory)
}

fn ensure_directory(
    path: &Path,
    sync_directory: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    let path = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    };
    match std::fs::create_dir(path) {
        Ok(()) => {}
        Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
            if !std::fs::metadata(path)
                .map_err(|source| io_error("inspect cache directory", path, source))?
                .is_dir()
            {
                return Err(io_error(
                    "create cache directory",
                    path,
                    io::Error::from(io::ErrorKind::NotADirectory),
                ));
            }
        }
        Err(source) => return Err(io_error("create cache directory", path, source)),
    }
    if let Some(parent) = path.parent() {
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        sync_directory(parent)?;
    }
    Ok(())
}

#[cfg(unix)]
fn sync_cache_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|source| io_error("sync cache directory", path, source))
}

#[cfg(not(unix))]
fn sync_cache_directory(_path: &Path) -> Result<()> {
    Ok(())
}

fn open_cache_file(path: &Path, resource: &'static str) -> Result<(File, bool)> {
    match OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(file) => Ok((file, true)),
        Err(source) if source.kind() == io::ErrorKind::AlreadyExists => OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map(|file| (file, false))
            .map_err(|source| io_error(resource, path, source)),
        Err(source) => Err(io_error(resource, path, source)),
    }
}

fn open_existing_base(path: &Path) -> Result<Option<File>> {
    match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => Ok(Some(file)),
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(io_error("open sparse database", path, source)),
    }
}

fn open_base(path: &Path) -> Result<(File, bool)> {
    match OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(file) => Ok((file, true)),
        Err(source) if source.kind() == io::ErrorKind::AlreadyExists => OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map(|file| (file, false))
            .map_err(|source| io_error("open sparse database", path, source)),
        Err(source) => Err(io_error("create sparse database", path, source)),
    }
}

#[cfg(unix)]
fn read_exact_at(file: &File, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;

    while !bytes.is_empty() {
        match file.read_at(bytes, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => {
                offset += read as u64;
                bytes = &mut bytes[read..];
            }
            Err(source) if source.kind() == io::ErrorKind::Interrupted => {}
            Err(source) => return Err(source),
        }
    }
    Ok(())
}

#[cfg(unix)]
fn write_all_at(file: &File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;

    while !bytes.is_empty() {
        match file.write_at(bytes, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => {
                offset += written as u64;
                bytes = &bytes[written..];
            }
            Err(source) if source.kind() == io::ErrorKind::Interrupted => {}
            Err(source) => return Err(source),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;

    while !bytes.is_empty() {
        match file.seek_read(bytes, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => {
                offset += read as u64;
                bytes = &mut bytes[read..];
            }
            Err(source) if source.kind() == io::ErrorKind::Interrupted => {}
            Err(source) => return Err(source),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn write_all_at(file: &File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;

    while !bytes.is_empty() {
        match file.seek_write(bytes, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => {
                offset += written as u64;
                bytes = &bytes[written..];
            }
            Err(source) if source.kind() == io::ErrorKind::Interrupted => {}
            Err(source) => return Err(source),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
static SEEK_IO_LOCK: Mutex<()> = Mutex::new(());

#[cfg(not(any(unix, windows)))]
fn read_exact_at(file: &File, bytes: &mut [u8], offset: u64) -> io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};

    let _guard = SEEK_IO_LOCK
        .lock()
        .map_err(|_| io::Error::other("positional I/O lock is poisoned"))?;
    let mut file = file.try_clone()?;
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(bytes)
}

#[cfg(not(any(unix, windows)))]
fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let _guard = SEEK_IO_LOCK
        .lock()
        .map_err(|_| io::Error::other("positional I/O lock is poisoned"))?;
    let mut file = file.try_clone()?;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(bytes)
}

async fn run_blocking<T>(
    operation: &'static str,
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T>
where
    T: Send + 'static,
{
    crate::blocking::spawn(task)
        .await
        .map_err(|source| CacheError::BlockingTask { operation, source })?
}

fn io_error(operation: &'static str, path: impl AsRef<Path>, source: io::Error) -> CacheError {
    CacheError::Io {
        operation,
        path: path.as_ref().to_owned(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use crate::format::{DatabaseId, Generation};

    use super::*;

    #[tokio::test]
    async fn stable_view_lock_survives_validity_replacement() {
        let directory = tempfile::tempdir().unwrap();
        let identity = CacheIdentity::new(
            DatabaseId::parse("stable-view-lock").unwrap(),
            Generation::parse("1234567890abcdef1234567890abcdef").unwrap(),
            Sha256Hash::digest(b"stable-view-lock-manifest"),
            512,
            4,
        )
        .unwrap();
        let cache = ManifestCache::open(directory.path(), identity.clone())
            .await
            .unwrap();

        cache.inner.validity().unwrap().compact().unwrap();
        let error = ManifestCache::open(directory.path(), identity.clone())
            .await
            .unwrap_err();
        assert!(matches!(error, CacheError::Busy { .. }));

        drop(cache);
        ManifestCache::open(directory.path(), identity)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn identity_mismatch_does_not_repair_or_truncate_base() {
        let directory = tempfile::tempdir().unwrap();
        let database_id = DatabaseId::parse("non-destructive-identity").unwrap();
        let generation = Generation::parse("1234567890abcdef1234567890abcdef").unwrap();
        let manifest = Sha256Hash::digest(b"non-destructive-identity-manifest");
        let identity =
            CacheIdentity::new(database_id.clone(), generation, manifest, 512, 3).unwrap();
        let cache = ManifestCache::open(directory.path(), identity.clone())
            .await
            .unwrap();
        let base_path = cache.base_path().to_owned();
        drop(cache);
        let before = std::fs::metadata(&base_path).unwrap().len();
        assert_eq!(before, 3 * 512);

        let error = ManifestCache::open(
            directory.path(),
            CacheIdentity::new(database_id.clone(), generation, manifest, 1_024, 3).unwrap(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            CacheError::IdentityMismatch { field: "page size" }
        ));
        assert_eq!(std::fs::metadata(&base_path).unwrap().len(), before);

        let error = ManifestCache::open(
            directory.path(),
            CacheIdentity::new(database_id.clone(), generation, manifest, 512, 4).unwrap(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            CacheError::IdentityMismatch {
                field: "initial page count"
            }
        ));
        assert_eq!(std::fs::metadata(&base_path).unwrap().len(), before);

        std::fs::remove_file(&base_path).unwrap();
        let error = ManifestCache::open(
            directory.path(),
            CacheIdentity::new(database_id, generation, manifest, 1_024, 3).unwrap(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            CacheError::IdentityMismatch { field: "page size" }
        ));
        assert!(!base_path.exists());

        let cache = ManifestCache::open(directory.path(), identity)
            .await
            .unwrap();
        assert_eq!(cache.size_bytes(), before);
    }

    #[tokio::test]
    async fn empty_journal_without_base_resumes_fresh_initialization() {
        let directory = tempfile::tempdir().unwrap();
        let identity = CacheIdentity::new(
            DatabaseId::parse("resume-fresh-initialization").unwrap(),
            Generation::parse("1234567890abcdef1234567890abcdef").unwrap(),
            Sha256Hash::digest(b"resume-fresh-initialization-manifest"),
            512,
            4,
        )
        .unwrap();
        let paths = CachePaths::new(directory.path().to_owned(), &identity);
        std::fs::create_dir_all(paths.view()).unwrap();
        drop(open_cache_file(paths.lock(), "view lock").unwrap());
        drop(open_cache_file(paths.validity(), "validity journal").unwrap());
        assert!(!paths.base().exists());

        let cache = ManifestCache::open(directory.path(), identity)
            .await
            .unwrap();
        assert_eq!(cache.page_count(), 4);
        assert_eq!(cache.remote_page_limit(), 4);
        assert_eq!(
            cache
                .lookup_page(PageNumber::new(1).unwrap())
                .await
                .unwrap(),
            CacheLookup::RemoteMiss
        );
        assert!(cache.base_path().exists());
    }

    #[test]
    fn directory_sync_failure_is_retried_for_an_existing_upper_component() {
        let directory = tempfile::tempdir().unwrap();
        let cache_root = directory.path().join("cache");
        let identity = CacheIdentity::new(
            DatabaseId::parse("retry-directory-sync").unwrap(),
            Generation::parse("1234567890abcdef1234567890abcdef").unwrap(),
            Sha256Hash::digest(b"retry-directory-sync-manifest"),
            512,
            4,
        )
        .unwrap();
        let paths = CachePaths::new(cache_root.clone(), &identity);
        let mut injected = false;
        let error = create_cache_directories_with(&paths, |parent| {
            if parent == cache_root && !injected {
                injected = true;
                return Err(io_error(
                    "sync cache directory",
                    parent,
                    io::Error::other("injected parent sync failure"),
                ));
            }
            Ok(())
        })
        .unwrap_err();
        assert!(matches!(error, CacheError::Io { .. }));
        assert!(cache_root.join(identity.database_id().as_str()).is_dir());

        let mut retried = false;
        create_cache_directories_with(&paths, |parent| {
            retried |= parent == cache_root;
            Ok(())
        })
        .unwrap();
        assert!(retried);
    }
}
