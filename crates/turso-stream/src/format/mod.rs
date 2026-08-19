//! Runtime-independent TursoStream metadata and pack encoding.

mod codec;
mod head;
mod ids;
mod index;
mod manifest;
mod pack;

use serde::{de::DeserializeOwned, Serialize};
use thiserror::Error;

pub use codec::ChunkCodecV1;
pub use head::HeadV1;
pub use ids::{CommitSeq, DatabaseId, Generation, ObjectKey, Revision, Sha256Hash};
pub use index::{ChunkDescriptorV1, CommitDirectoryEntryV1, PackIndexV1, PageVersionEntryV1};
pub use manifest::{
    ByteRangeV1, ManifestV1, ManifestV1Params, PackKindV1, PackRefV1, PackRefV1Params,
    PageLocatorV1,
};
pub use pack::{
    decode_pack_v1, decode_pack_v1_for_ref, decode_page_one_v1, encode_pack_v1, DecodedChunkV1,
    DecodedPackCommitV1, DecodedPackV1, DecodedPageV1, EncodedPackV1, PackCommitV1, PackFooterV1,
    PackHeaderV1, PackHistoryV1, PackOptionsV1, PackPageV1, PackV1Params, VerifiedPackFooterV1,
    VerifiedPackLayoutV1, DEFAULT_CHUNK_TARGET_BYTES_V1, MAX_CHUNK_COMPRESSED_BYTES_V1,
    MAX_CHUNK_TARGET_BYTES_V1, MAX_CHUNK_UNCOMPRESSED_BYTES_V1, MAX_INDEX_BYTES_V1,
    MAX_PACK_BYTES_V1, MAX_PACK_UNCOMPRESSED_BYTES_V1, MIN_CHUNK_TARGET_BYTES_V1,
    PACK_HEADER_SIZE_V1, PACK_RECORD_HEADER_SIZE_V1, PACK_TRAILER_SIZE_V1,
};

/// The only metadata format version understood by this crate.
pub const FORMAT_VERSION_V1: u32 = 1;

/// Maximum number of delta packs referenced by one v1 manifest.
pub const MAX_DELTA_PACKS_V1: usize = 16;

/// Maximum encoded size of a v1 HEAD document.
pub const MAX_HEAD_BYTES_V1: usize = 4 * 1024;

/// Maximum encoded size of a v1 manifest document.
pub const MAX_MANIFEST_BYTES_V1: usize = 64 * 1024;

/// A canonical metadata document and its content hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedMetadata {
    bytes: Vec<u8>,
    sha256: Sha256Hash,
}

impl EncodedMetadata {
    fn new(bytes: Vec<u8>) -> Self {
        let sha256 = Sha256Hash::digest(&bytes);
        Self { bytes, sha256 }
    }

    /// Returns the canonical JSON bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns the hash of the canonical bytes.
    pub const fn sha256(&self) -> Sha256Hash {
        self.sha256
    }

    /// Consumes the document into its bytes and hash.
    pub fn into_parts(self) -> (Vec<u8>, Sha256Hash) {
        (self.bytes, self.sha256)
    }
}

/// Fail-closed metadata and pack-format errors.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum FormatError {
    #[error("invalid JSON metadata: {source}")]
    Json {
        #[from]
        source: serde_json::Error,
    },
    #[error("{kind} metadata is not canonical JSON")]
    NonCanonicalJson { kind: &'static str },
    #[error("unsupported {kind} format version {found}; supported version is {supported}")]
    UnsupportedVersion {
        kind: &'static str,
        found: u64,
        supported: u32,
    },
    #[error("{kind} metadata is {actual} bytes; maximum is {maximum} bytes")]
    MetadataTooLarge {
        kind: &'static str,
        actual: usize,
        maximum: usize,
    },
    #[error("invalid {kind} identifier")]
    InvalidIdentifier { kind: &'static str },
    #[error("invalid object key: {reason}")]
    InvalidObjectKey { reason: &'static str },
    #[error("invalid SHA-256 encoding")]
    InvalidSha256,
    #[error("{counter} overflow")]
    CounterOverflow { counter: &'static str },
    #[error("invalid SQLite page size {page_size}")]
    InvalidPageSize { page_size: u32 },
    #[error("database size must contain at least one page")]
    InvalidDatabaseSize,
    #[error("invalid {field} byte range")]
    InvalidRange { field: &'static str },
    #[error("{field} does not match the metadata lineage")]
    LineageMismatch { field: &'static str },
    #[error("{object} content hash does not match")]
    HashMismatch { object: &'static str },
    #[error("{object} object key does not match its content address")]
    ObjectKeyMismatch { object: &'static str },
    #[error("invalid pack reference: {reason}")]
    InvalidPack { reason: &'static str },
    #[error("invalid pack {section}: {reason}")]
    InvalidPackBytes {
        section: &'static str,
        reason: &'static str,
    },
    #[error("pack {resource} is {actual} bytes; maximum is {maximum} bytes")]
    PackLimitExceeded {
        resource: &'static str,
        actual: u64,
        maximum: u64,
    },
    #[error("pack {section} is truncated: expected {expected} bytes, got {actual}")]
    TruncatedPack {
        section: &'static str,
        expected: usize,
        actual: usize,
    },
    #[error("unsupported pack chunk codec {codec}")]
    UnsupportedPackCodec { codec: u8 },
    #[error("duplicate pack commit sequence {commit_seq}")]
    DuplicateCommit { commit_seq: u64 },
    #[error("LZ4 chunk compression failed")]
    ChunkCompression,
    #[error("LZ4 chunk decompression failed")]
    ChunkDecompression,
    #[error("decoded chunk size does not match its directory entry")]
    ChunkSizeMismatch,
    #[error("invalid chunk target {actual} bytes; expected {minimum}..={maximum} bytes")]
    InvalidChunkTarget {
        actual: u32,
        minimum: u32,
        maximum: u32,
    },
    #[error("manifest contains {actual} delta packs; maximum is {maximum}")]
    TooManyDeltaPacks { actual: usize, maximum: usize },
}

/// Result type for format operations.
pub type Result<T> = std::result::Result<T, FormatError>;

pub(crate) fn validate_page_size(page_size: u32) -> Result<()> {
    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(FormatError::InvalidPageSize { page_size });
    }
    Ok(())
}

pub(crate) fn encode_canonical<T: Serialize>(
    value: &T,
    kind: &'static str,
    maximum: usize,
) -> Result<EncodedMetadata> {
    let mut bytes = Vec::with_capacity(1024);
    serde_json::to_writer(&mut bytes, value)?;
    bytes.push(b'\n');
    if bytes.len() > maximum {
        return Err(FormatError::MetadataTooLarge {
            kind,
            actual: bytes.len(),
            maximum,
        });
    }
    Ok(EncodedMetadata::new(bytes))
}

pub(crate) fn decode_canonical<T>(bytes: &[u8], kind: &'static str, maximum: usize) -> Result<T>
where
    T: DeserializeOwned + Serialize,
{
    if bytes.len() > maximum {
        return Err(FormatError::MetadataTooLarge {
            kind,
            actual: bytes.len(),
            maximum,
        });
    }

    #[derive(serde::Deserialize)]
    struct VersionProbe {
        format_version: u64,
    }

    let version = serde_json::from_slice::<VersionProbe>(bytes)?.format_version;
    if version != u64::from(FORMAT_VERSION_V1) {
        return Err(FormatError::UnsupportedVersion {
            kind,
            found: version,
            supported: FORMAT_VERSION_V1,
        });
    }

    let value = serde_json::from_slice(bytes)?;
    if encode_canonical(&value, kind, maximum)?.bytes() != bytes {
        return Err(FormatError::NonCanonicalJson { kind });
    }
    Ok(value)
}
