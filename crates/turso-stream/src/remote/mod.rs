//! Provider-neutral exact-key object storage.

use std::ops::Range;

pub use ::object_store::PutPayload;
use async_trait::async_trait;
use bytes::Bytes;
use thiserror::Error;

use crate::format::ObjectKey;

pub mod conformance;
mod memory;
mod object_store;

pub use memory::MemoryRemoteStore;
pub use object_store::{
    MultipartPolicy, ObjectStoreClientPool, ObjectStoreRemoteStore, S3Credentials, S3Profile,
    S3RemoteConfig, DEFAULT_ATOMIC_PUT_LIMIT, DEFAULT_MULTIPART_CONCURRENCY,
    DEFAULT_MULTIPART_PART_SIZE, DEFAULT_MULTIPART_THRESHOLD, R2_MULTIPART_CONCURRENCY,
};

/// Result type for remote storage operations.
pub type Result<T> = std::result::Result<T, RemoteError>;

/// The provider tokens that identify one exact object version.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectVersion {
    e_tag: Option<String>,
    version: Option<String>,
}

impl ObjectVersion {
    /// Preserves the provider's ETag and version identifier without interpreting either.
    pub fn from_parts(e_tag: Option<String>, version: Option<String>) -> Self {
        Self {
            e_tag: nonempty(e_tag),
            version: nonempty(version),
        }
    }

    /// Returns the provider ETag, including any provider-specific quoting.
    pub fn e_tag(&self) -> Option<&str> {
        self.e_tag.as_deref()
    }

    /// Returns the provider version identifier.
    pub fn provider_version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Whether this token can guard a conditional update.
    pub fn is_usable(&self) -> bool {
        self.e_tag.is_some() || self.version.is_some()
    }

    fn as_update_version(&self) -> ::object_store::UpdateVersion {
        ::object_store::UpdateVersion {
            e_tag: self.e_tag.clone(),
            version: self.version.clone(),
        }
    }
}

fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

/// An exact object read and the token that identified it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteObject {
    body: Bytes,
    version: ObjectVersion,
}

impl RemoteObject {
    /// Constructs a successful exact read for a custom [`RemoteStore`] backend.
    pub fn from_parts(body: Bytes, version: ObjectVersion) -> Self {
        Self { body, version }
    }

    /// Returns the complete object bytes.
    pub fn body(&self) -> &Bytes {
        &self.body
    }

    /// Returns the provider version read with the object.
    pub fn version(&self) -> &ObjectVersion {
        &self.version
    }

    /// Splits the result into its complete bytes and provider version.
    pub fn into_parts(self) -> (Bytes, ObjectVersion) {
        (self.body, self.version)
    }
}

/// Metadata returned only by maintenance listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteObjectMetadata {
    key: ObjectKey,
    size: u64,
    version: ObjectVersion,
}

impl RemoteObjectMetadata {
    /// Constructs one listing result for a custom [`RemoteStoreMaintenance`] backend.
    pub fn from_parts(key: ObjectKey, size: u64, version: ObjectVersion) -> Self {
        Self { key, size, version }
    }

    /// Returns the canonical protocol key.
    pub fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// Returns the object size in bytes.
    pub const fn size(&self) -> u64 {
        self.size
    }

    /// Returns the provider version from the listing result.
    pub fn version(&self) -> &ObjectVersion {
        &self.version
    }
}

/// Typed storage failures; callers can distinguish clean conflicts from ambiguous writes.
#[derive(Debug, Error)]
pub enum RemoteError {
    /// An exact key was absent.
    #[error("remote object {key} was not found")]
    NotFound { key: ObjectKey },
    /// The requested half-open range was empty or could not fit the backend offset type.
    #[error("invalid byte range {start}..{end}")]
    InvalidRange { start: u64, end: u64 },
    /// The requested range exceeded the current object size.
    #[error("range {start}..{end} exceeds remote object {key} size {size}")]
    RangeOutOfBounds {
        key: ObjectKey,
        start: u64,
        end: u64,
        size: u64,
    },
    /// A create-only retry found different bytes at the same key.
    #[error("create-only object {key} already exists with different content")]
    CreateConflict { key: ObjectKey },
    /// A compare-and-swap cleanly lost to another version.
    #[error("compare-and-swap conflict for {key}")]
    CasConflict { key: ObjectKey },
    /// The backend does not provide usable conditional writes.
    #[error("compare-and-swap is unsupported for {key}: {reason}")]
    CasUnsupported { key: ObjectKey, reason: String },
    /// A read or write returned no token that can guard a subsequent update.
    #[error("remote object {key} has no ETag or provider version")]
    MissingVersionToken { key: ObjectKey },
    /// The payload cannot use a provider's atomic conditional PUT.
    #[error("atomic write for {key} is {size} bytes, above the configured {limit}-byte limit")]
    AtomicWriteTooLarge {
        key: ObjectKey,
        size: u64,
        limit: u64,
    },
    /// The capability probe key was not unique.
    #[error("remote capability probe key {key} already exists")]
    ProbeKeyInUse { key: ObjectKey },
    /// A backend read or maintenance operation failed definitively.
    #[error("remote {operation} failed for {key}: {source}")]
    Backend {
        operation: &'static str,
        key: ObjectKey,
        #[source]
        source: ::object_store::Error,
    },
    /// A write failed without a definitive precondition response.
    #[error("remote {operation} for {key} may have committed: {source}")]
    AmbiguousWrite {
        operation: &'static str,
        key: ObjectKey,
        #[source]
        source: ::object_store::Error,
    },
    /// Configuration cannot construct a correct backend.
    #[error("invalid remote-store configuration: {reason}")]
    Configuration { reason: String },
    /// A backend violated the provider-neutral contract.
    #[error("remote-store conformance failed: {reason}")]
    Conformance { reason: String },
    /// In-process state could not be accessed.
    #[error("remote-store internal failure: {reason}")]
    Internal { reason: &'static str },
}

impl RemoteError {
    /// Whether this is a clean create conflict with a different body.
    pub const fn is_create_conflict(&self) -> bool {
        matches!(self, Self::CreateConflict { .. })
    }

    /// Whether this is a clean, authoritative CAS loss.
    pub const fn is_cas_conflict(&self) -> bool {
        matches!(self, Self::CasConflict { .. })
    }

    /// Whether writer construction must fail because CAS is unavailable.
    pub const fn is_cas_unsupported(&self) -> bool {
        matches!(
            self,
            Self::CasUnsupported { .. } | Self::MissingVersionToken { .. }
        )
    }
}

/// Exact-key operations used by readers and publishers.
#[async_trait]
pub trait RemoteStore: Send + Sync {
    /// Reads the complete object and its provider version.
    async fn get(&self, key: &ObjectKey) -> Result<RemoteObject>;

    /// Reads exactly one nonempty, bounded half-open byte range.
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes>;

    /// Creates an immutable object, treating an existing identical body as success.
    async fn create(&self, key: &ObjectKey, body: PutPayload) -> Result<ObjectVersion>;

    /// Replaces an object only when the preserved provider conditional token still matches.
    async fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: &ObjectVersion,
        body: PutPayload,
    ) -> Result<ObjectVersion>;
}

/// Listing and deletion are intentionally unavailable to normal read/write paths.
#[async_trait]
pub trait RemoteStoreMaintenance: Send + Sync {
    /// Lists metadata under a canonical key prefix.
    async fn list(&self, prefix: &ObjectKey) -> Result<Vec<RemoteObjectMetadata>>;

    /// Deletes one exact key; deleting an absent key succeeds.
    async fn delete(&self, key: &ObjectKey) -> Result<()>;
}

/// A store that passed the same create/CAS probe used by provider CI jobs.
#[derive(Debug, Clone)]
pub struct WriterRemoteStore<S> {
    inner: S,
}

impl<S> WriterRemoteStore<S>
where
    S: RemoteStore,
{
    /// Fails closed unless the backend passes the writer capability probe.
    ///
    /// This variant needs no delete permission and leaves the disposable probe object in place.
    pub async fn new(inner: S, probe_key: &ObjectKey) -> Result<Self> {
        conformance::probe_writer_capability(&inner, probe_key).await?;
        Ok(Self { inner })
    }

    /// Returns the verified store.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Consumes the wrapper and returns the verified store.
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S> WriterRemoteStore<S>
where
    S: RemoteStore + RemoteStoreMaintenance,
{
    /// Runs the same probe and deletes its object before returning.
    pub async fn new_with_cleanup(inner: S, probe_key: &ObjectKey) -> Result<Self> {
        conformance::run_remote_store_conformance(&inner, probe_key).await?;
        Ok(Self { inner })
    }
}

#[async_trait]
impl<S: RemoteStore> RemoteStore for WriterRemoteStore<S> {
    async fn get(&self, key: &ObjectKey) -> Result<RemoteObject> {
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(key, range).await
    }

    async fn create(&self, key: &ObjectKey, body: PutPayload) -> Result<ObjectVersion> {
        self.inner.create(key, body).await
    }

    async fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: &ObjectVersion,
        body: PutPayload,
    ) -> Result<ObjectVersion> {
        self.inner.compare_and_swap(key, expected, body).await
    }
}

fn checked_range(range: &Range<u64>) -> Result<Range<usize>> {
    if range.start >= range.end {
        return Err(RemoteError::InvalidRange {
            start: range.start,
            end: range.end,
        });
    }
    let start = usize::try_from(range.start).map_err(|_| RemoteError::InvalidRange {
        start: range.start,
        end: range.end,
    })?;
    let end = usize::try_from(range.end).map_err(|_| RemoteError::InvalidRange {
        start: range.start,
        end: range.end,
    })?;
    Ok(start..end)
}

fn key_is_within_prefix(key: &ObjectKey, prefix: &ObjectKey) -> bool {
    key == prefix
        || key
            .as_str()
            .strip_prefix(prefix.as_str())
            .is_some_and(|suffix| suffix.starts_with('/'))
}
