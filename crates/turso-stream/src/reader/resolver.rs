use std::{
    collections::HashMap,
    future::Future,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use tokio::sync::RwLock;

use crate::{
    cache::{CacheIdentity, CacheLookup, ManifestCache, PageNumber, StoreIfMissing},
    format::{
        decode_page_one_v1, DatabaseId, FormatError, Generation, HeadV1, ManifestV1, ObjectKey,
        PackFooterV1, PackKindV1, PackRefV1, Sha256Hash, VerifiedPackLayoutV1,
    },
    remote::RemoteStore,
};

use super::ReaderError;

const SQLITE_HEADER_BYTES: usize = 100;
const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

/// Identity, cache location, and timeout policy for one pinned open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderRequest {
    database_id: DatabaseId,
    generation: Generation,
    cache_root: PathBuf,
    remote_timeout: Option<Duration>,
}

impl ReaderRequest {
    /// Pins the current view for a database lineage.
    pub fn new(
        database_id: DatabaseId,
        generation: Generation,
        cache_root: impl Into<PathBuf>,
    ) -> Self {
        Self {
            database_id,
            generation,
            cache_root: cache_root.into(),
            remote_timeout: Some(Duration::from_secs(30)),
        }
    }

    /// Overrides the deadline for each exact remote read.
    pub const fn with_remote_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.remote_timeout = timeout;
        self
    }

    /// Returns the requested database identity.
    pub fn database_id(&self) -> &DatabaseId {
        &self.database_id
    }

    /// Returns the requested generation.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Returns the cache root.
    pub fn cache_root(&self) -> &Path {
        &self.cache_root
    }

    /// Returns the per-operation remote deadline.
    pub const fn remote_timeout(&self) -> Option<Duration> {
        self.remote_timeout
    }
}

/// Immutable remote authority selected by the HEAD read at open time.
#[derive(Debug, Clone)]
pub struct PinnedView {
    head: HeadV1,
    manifest: Arc<ManifestV1>,
}

impl PinnedView {
    /// Returns the pinned HEAD document.
    pub fn head(&self) -> &HeadV1 {
        &self.head
    }

    /// Returns the authenticated immutable manifest.
    pub fn manifest(&self) -> &ManifestV1 {
        &self.manifest
    }

    /// Returns the manifest hash that scopes all local cache state.
    pub const fn manifest_sha256(&self) -> Sha256Hash {
        self.head.manifest_sha256()
    }
}

/// Resolves pages against one manifest and never follows a later HEAD.
pub struct PageResolver {
    store: Arc<dyn RemoteStore>,
    view: PinnedView,
    cache: ManifestCache,
    remote_timeout: Option<Duration>,
    layouts: RwLock<HashMap<Sha256Hash, Arc<VerifiedPackLayoutV1>>>,
}

impl std::fmt::Debug for PageResolver {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PageResolver")
            .field("view", &self.view)
            .field("cache", &self.cache)
            .field("remote_timeout", &self.remote_timeout)
            .finish_non_exhaustive()
    }
}

impl PageResolver {
    /// Pins metadata, opens its cache namespace, and verifies page one.
    pub async fn pin(
        store: Arc<dyn RemoteStore>,
        request: &ReaderRequest,
    ) -> Result<Arc<Self>, ReaderError> {
        let head_key = ObjectKey::head(&request.database_id);
        let head_object =
            remote_with_timeout(request.remote_timeout, "HEAD read", store.get(&head_key)).await?;
        let head = HeadV1::decode(head_object.body())?;
        if head.database_id() != &request.database_id {
            return Err(ReaderError::IdentityMismatch {
                field: "database ID",
            });
        }
        if head.generation() != request.generation {
            return Err(ReaderError::IdentityMismatch {
                field: "generation",
            });
        }

        let manifest_object = remote_with_timeout(
            request.remote_timeout,
            "manifest read",
            store.get(head.manifest_key()),
        )
        .await?;
        let manifest = Arc::new(head.decode_manifest(manifest_object.body())?);
        let cache = ManifestCache::open(
            &request.cache_root,
            CacheIdentity::new(
                request.database_id.clone(),
                request.generation,
                head.manifest_sha256(),
                manifest.page_size(),
                manifest.database_size_pages(),
            )?,
        )
        .await?;
        let resolver = Arc::new(Self {
            store,
            view: PinnedView { head, manifest },
            cache,
            remote_timeout: request.remote_timeout,
            layouts: RwLock::new(HashMap::new()),
        });
        resolver.prefetch_page_one().await?;
        Ok(resolver)
    }

    /// Returns one verified page, or EOF only beyond the pinned database size.
    pub async fn read_page(&self, page_number: PageNumber) -> Result<Option<Bytes>, ReaderError> {
        match self.cache.lookup_page(page_number).await? {
            CacheLookup::Hit(bytes) => return Ok(Some(bytes)),
            CacheLookup::LocalOnlyMiss => return self.local_only_miss(page_number),
            CacheLookup::RemoteMiss => {}
        }

        let bytes = self.fetch_remote_page(page_number).await?;
        let winner = self.cache.store_if_missing(page_number, bytes).await?;
        match winner {
            StoreIfMissing::Stored(bytes) | StoreIfMissing::Existing(bytes) => Ok(Some(bytes)),
            StoreIfMissing::Ineligible => self.local_only_miss(page_number),
        }
    }

    /// Returns the immutable authority selected during pinning.
    pub fn view(&self) -> &PinnedView {
        &self.view
    }

    /// Returns the local cache for checkpoint-only writes.
    pub fn cache(&self) -> &ManifestCache {
        &self.cache
    }

    fn local_only_miss(&self, page_number: PageNumber) -> Result<Option<Bytes>, ReaderError> {
        if page_number.get() > self.cache.page_count() {
            Ok(None)
        } else {
            Err(ReaderError::MissingPage {
                page_number: page_number.get(),
            })
        }
    }

    async fn prefetch_page_one(&self) -> Result<(), ReaderError> {
        let page_one = PageNumber::new(1)?;
        let bytes = match self.cache.lookup_page(page_one).await? {
            CacheLookup::Hit(bytes) => bytes,
            CacheLookup::LocalOnlyMiss => {
                return Err(ReaderError::MissingPage { page_number: 1 });
            }
            CacheLookup::RemoteMiss => {
                let locator = self.view.manifest.page_one();
                let reference = self
                    .view
                    .manifest
                    .pack(locator.pack_sha256())
                    .ok_or(ReaderError::MissingPage { page_number: 1 })?;
                let compressed = self
                    .get_range(
                        reference,
                        byte_range(locator.chunk_range()),
                        "page-one chunk read",
                    )
                    .await?;
                let page = decode_page_one_v1(&self.view.manifest, &compressed)?;
                self.cache
                    .store_if_missing(page_one, Bytes::from(page.into_bytes()))
                    .await?
                    .into_bytes()
                    .ok_or(ReaderError::MissingPage { page_number: 1 })?
            }
        };
        validate_sqlite_header(&bytes, self.view.manifest.page_size())
    }

    async fn fetch_remote_page(&self, page_number: PageNumber) -> Result<Bytes, ReaderError> {
        let manifest = &self.view.manifest;
        let packs = manifest
            .delta_packs()
            .iter()
            .chain(std::iter::once(manifest.base_pack()));
        for reference in packs {
            let summary_contains = page_number.get() >= reference.min_page_number()
                && page_number.get() <= reference.max_page_number();
            if !summary_contains
                && (reference.kind() == PackKindV1::Base
                    || page_number.get() < reference.min_page_number())
            {
                continue;
            }

            // A high-side summary miss may still hide a shrink below this page.
            // V1 has no trusted size floor, so correctness requires its commit directory.
            let layout = self.layout(reference).await?;
            let truncation = layout.index().commits().iter().rev().find(|commit| {
                commit.commit_seq() <= manifest.commit_seq()
                    && commit.database_size_pages() < page_number.get()
            });
            let entry = if summary_contains {
                layout
                    .index()
                    .find_page(page_number.get(), manifest.commit_seq())
                    .copied()
            } else {
                None
            };
            let Some(entry) = entry.filter(|entry| {
                truncation.is_none_or(|commit| entry.commit_seq() > commit.commit_seq())
            }) else {
                if truncation.is_some() {
                    return Err(ReaderError::MissingPage {
                        page_number: page_number.get(),
                    });
                }
                continue;
            };
            let compressed = self
                .get_range(
                    reference,
                    byte_range(layout.chunk_range(entry.chunk_id())?),
                    "pack chunk read",
                )
                .await?;
            let page = layout.decode_page(entry, &compressed)?;
            if page.page_number() != page_number.get()
                || page.database_size_pages() < page_number.get()
            {
                return Err(ReaderError::DecodedPageMismatch {
                    page_number: page_number.get(),
                });
            }
            return Ok(Bytes::from(page.into_bytes()));
        }
        Err(ReaderError::MissingPage {
            page_number: page_number.get(),
        })
    }

    async fn layout(
        &self,
        reference: &PackRefV1,
    ) -> Result<Arc<VerifiedPackLayoutV1>, ReaderError> {
        if let Some(layout) = self.layouts.read().await.get(&reference.sha256()).cloned() {
            return Ok(layout);
        }

        let metadata = self
            .get_range(
                reference,
                reference.index_range().offset()..reference.size_bytes(),
                "pack metadata read",
            )
            .await?;
        let index_length = usize::try_from(reference.index_range().length()).map_err(|_| {
            FormatError::PackLimitExceeded {
                resource: "index",
                actual: reference.index_range().length(),
                maximum: usize::MAX as u64,
            }
        })?;
        let index = metadata
            .get(..index_length)
            .ok_or(FormatError::TruncatedPack {
                section: "pack metadata",
                expected: index_length,
                actual: metadata.len(),
            })?;
        let trailer = metadata
            .get(index_length..)
            .ok_or(FormatError::TruncatedPack {
                section: "pack metadata",
                expected: index_length,
                actual: metadata.len(),
            })?;
        let footer = PackFooterV1::decode_for_ref(reference.size_bytes(), trailer, reference)?;
        if footer.footer().page_size() != self.view.manifest.page_size() {
            return Err(ReaderError::PackPageSize {
                expected: self.view.manifest.page_size(),
                actual: footer.footer().page_size(),
            });
        }
        let decoded = Arc::new(footer.decode_index(index)?);
        let mut layouts = self.layouts.write().await;
        Ok(layouts
            .entry(reference.sha256())
            .or_insert_with(|| decoded.clone())
            .clone())
    }

    async fn get_range(
        &self,
        reference: &PackRefV1,
        range: Range<u64>,
        operation: &'static str,
    ) -> Result<Bytes, ReaderError> {
        remote_with_timeout(
            self.remote_timeout,
            operation,
            self.store.get_range(reference.object_key(), range),
        )
        .await
    }
}

fn byte_range(range: crate::format::ByteRangeV1) -> Range<u64> {
    range.offset()..range.end()
}

async fn remote_with_timeout<T, E, F>(
    timeout: Option<Duration>,
    operation: &'static str,
    future: F,
) -> Result<T, ReaderError>
where
    F: Future<Output = Result<T, E>>,
    ReaderError: From<E>,
{
    match timeout {
        Some(timeout) => tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| ReaderError::Timeout { operation, timeout })?
            .map_err(Into::into),
        None => future.await.map_err(Into::into),
    }
}

fn validate_sqlite_header(page: &[u8], expected_page_size: u32) -> Result<(), ReaderError> {
    if page.len() < SQLITE_HEADER_BYTES || page.get(..SQLITE_MAGIC.len()) != Some(SQLITE_MAGIC) {
        return Err(ReaderError::InvalidSqliteHeader {
            reason: "missing SQLite format header",
        });
    }
    let encoded = u16::from_be_bytes([page[16], page[17]]);
    let actual_page_size = if encoded == 1 {
        65_536
    } else {
        u32::from(encoded)
    };
    if actual_page_size != expected_page_size {
        return Err(ReaderError::InvalidSqliteHeader {
            reason: "page size does not match the pinned manifest",
        });
    }
    Ok(())
}
