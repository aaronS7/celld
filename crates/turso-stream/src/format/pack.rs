//! Pack v1 framing, encoding, and exact-range verification.
//!
//! Layout: fixed header, LZ4 frames, page index, commit directory, chunk
//! directory, fixed trailer. Fixed-width integers are big-endian.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use super::{
    codec::{compress, decompress_exact},
    index::{encode_sections, ChunkDescriptorV1, CommitDirectoryEntryV1, PageVersionEntryV1},
    validate_page_size, ByteRangeV1, ChunkCodecV1, CommitSeq, DatabaseId, FormatError, Generation,
    ManifestV1, ObjectKey, PackIndexV1, PackKindV1, PackRefV1, PackRefV1Params, PageLocatorV1,
    Result, Sha256Hash, FORMAT_VERSION_V1,
};

const PACK_MAGIC_V1: &[u8; 8] = b"TSPACK01";
const PACK_TRAILER_MAGIC_V1: &[u8; 8] = b"TSPTRLR1";
const ROOT_DOMAIN_V1: &[u8] = b"TursoStream pack root v1\0";
const COLLAPSED_HISTORY_FLAG: u32 = 1;
const KNOWN_FLAGS: u32 = COLLAPSED_HISTORY_FLAG;
/// Bytes in a v1 pack header.
pub const PACK_HEADER_SIZE_V1: usize = 256;
/// Bytes in a v1 page record header.
pub const PACK_RECORD_HEADER_SIZE_V1: usize = 32;
/// Bytes in a v1 pack trailer.
pub const PACK_TRAILER_SIZE_V1: usize = 256;
/// Default decoded chunk target.
pub const DEFAULT_CHUNK_TARGET_BYTES_V1: u32 = 128 * 1024;
/// Smallest configured decoded chunk target.
pub const MIN_CHUNK_TARGET_BYTES_V1: u32 = 64 * 1024;
/// Largest configured decoded chunk target.
pub const MAX_CHUNK_TARGET_BYTES_V1: u32 = 256 * 1024;
/// Largest decoded chunk accepted by v1 readers.
pub const MAX_CHUNK_UNCOMPRESSED_BYTES_V1: u32 = MAX_CHUNK_TARGET_BYTES_V1;
/// Defensive maximum for one encoded LZ4 frame.
pub const MAX_CHUNK_COMPRESSED_BYTES_V1: u64 = 2 * MAX_CHUNK_UNCOMPRESSED_BYTES_V1 as u64;
/// Defensive maximum for one combined pack index.
pub const MAX_INDEX_BYTES_V1: u64 = 16 * 1024 * 1024;
/// Defensive maximum for one encoded pack object.
pub const MAX_PACK_BYTES_V1: u64 = 64 * 1024 * 1024;
/// Defensive maximum for all decoded records in one pack.
pub const MAX_PACK_UNCOMPRESSED_BYTES_V1: u64 = 64 * 1024 * 1024;

/// Whether a delta pack retains every commit-visible page version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackHistoryV1 {
    /// Preserve all page versions for point-in-time recovery.
    Preserve,
    /// Keep only the newest version of each page in this pack.
    Collapse,
}

impl PackHistoryV1 {
    const fn flags(self) -> u32 {
        match self {
            Self::Preserve => 0,
            Self::Collapse => COLLAPSED_HISTORY_FLAG,
        }
    }

    fn from_flags(flags: u32) -> Result<Self> {
        if flags & !KNOWN_FLAGS != 0 {
            return invalid("header", "unknown pack flags");
        }
        Ok(if flags & COLLAPSED_HISTORY_FLAG == 0 {
            Self::Preserve
        } else {
            Self::Collapse
        })
    }
}

/// Pack encoding policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackOptionsV1 {
    chunk_target_bytes: u32,
    history: PackHistoryV1,
}

impl PackOptionsV1 {
    /// Creates a history-preserving policy with a bounded chunk target.
    pub fn new(chunk_target_bytes: u32) -> Result<Self> {
        if !(MIN_CHUNK_TARGET_BYTES_V1..=MAX_CHUNK_TARGET_BYTES_V1).contains(&chunk_target_bytes) {
            return Err(FormatError::InvalidChunkTarget {
                actual: chunk_target_bytes,
                minimum: MIN_CHUNK_TARGET_BYTES_V1,
                maximum: MAX_CHUNK_TARGET_BYTES_V1,
            });
        }
        Ok(Self {
            chunk_target_bytes,
            history: PackHistoryV1::Preserve,
        })
    }

    /// Selects whether earlier page versions may be collapsed.
    pub const fn with_history(mut self, history: PackHistoryV1) -> Self {
        self.history = history;
        self
    }

    /// Returns the decoded chunk target.
    pub const fn chunk_target_bytes(self) -> u32 {
        self.chunk_target_bytes
    }

    /// Returns the page-history policy.
    pub const fn history(self) -> PackHistoryV1 {
        self.history
    }
}

impl Default for PackOptionsV1 {
    fn default() -> Self {
        Self {
            chunk_target_bytes: DEFAULT_CHUNK_TARGET_BYTES_V1,
            history: PackHistoryV1::Preserve,
        }
    }
}

/// One page frame supplied to the pack encoder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackPageV1 {
    frame_number: u64,
    page_number: u32,
    bytes: Vec<u8>,
}

impl PackPageV1 {
    /// Creates a page frame. The encoder validates its byte length.
    pub fn new(frame_number: u64, page_number: u32, bytes: Vec<u8>) -> Result<Self> {
        if page_number == 0 {
            return invalid("record", "page numbers are 1-based");
        }
        Ok(Self {
            frame_number,
            page_number,
            bytes,
        })
    }

    /// Creates a snapshot page using its page number as the stable ordinal.
    pub fn snapshot(page_number: u32, bytes: Vec<u8>) -> Result<Self> {
        Self::new(u64::from(page_number), page_number, bytes)
    }

    /// Returns the WAL frame number or synthetic snapshot ordinal.
    pub const fn frame_number(&self) -> u64 {
        self.frame_number
    }

    /// Returns the 1-based SQLite page number.
    pub const fn page_number(&self) -> u32 {
        self.page_number
    }

    /// Returns the page bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Page frames sealed by one commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackCommitV1 {
    commit_seq: CommitSeq,
    database_size_pages: u32,
    pages: Vec<PackPageV1>,
}

impl PackCommitV1 {
    /// Creates a nonempty committed transaction.
    pub fn new(
        commit_seq: CommitSeq,
        database_size_pages: u32,
        pages: Vec<PackPageV1>,
    ) -> Result<Self> {
        if database_size_pages == 0 {
            return Err(FormatError::InvalidDatabaseSize);
        }
        if pages.is_empty() {
            return invalid("commit directory", "a source commit has no page frames");
        }
        if pages
            .iter()
            .any(|page| page.page_number > database_size_pages)
        {
            return invalid("record", "page number exceeds the committed database size");
        }
        Ok(Self {
            commit_seq,
            database_size_pages,
            pages,
        })
    }

    /// Returns the remote commit sequence.
    pub const fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the database size after the commit.
    pub const fn database_size_pages(&self) -> u32 {
        self.database_size_pages
    }

    /// Returns stored frames in source order.
    pub fn pages(&self) -> &[PackPageV1] {
        &self.pages
    }
}

/// Inputs for one v1 pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackV1Params {
    /// Database identity.
    pub database_id: DatabaseId,
    /// Database generation.
    pub generation: Generation,
    /// Snapshot or delta role.
    pub kind: PackKindV1,
    /// SQLite page size.
    pub page_size: u32,
    /// Commits in increasing sequence and frame order.
    pub commits: Vec<PackCommitV1>,
    /// Chunking and history policy.
    pub options: PackOptionsV1,
}

/// Metadata duplicated at the start of a pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackHeaderV1 {
    database_id: DatabaseId,
    generation: Generation,
    kind: PackKindV1,
    history: PackHistoryV1,
    page_size: u32,
    min_commit_seq: CommitSeq,
    max_commit_seq: CommitSeq,
    page_version_count: u64,
    commit_count: u32,
    chunk_count: u32,
}

impl PackHeaderV1 {
    /// Decodes an exact fixed-header range without an external trust anchor.
    pub fn decode_unverified(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != PACK_HEADER_SIZE_V1 {
            return Err(FormatError::TruncatedPack {
                section: "header",
                expected: PACK_HEADER_SIZE_V1,
                actual: bytes.len(),
            });
        }
        if &bytes[..8] != PACK_MAGIC_V1 {
            return invalid("header", "bad magic");
        }
        check_version(read_u16(bytes, 8), "pack")?;
        if read_u16(bytes, 10) as usize != PACK_HEADER_SIZE_V1 {
            return invalid("header", "invalid fixed-header size");
        }
        let history = PackHistoryV1::from_flags(read_u32(bytes, 12))?;
        let page_size = read_u32(bytes, 16);
        validate_page_size(page_size)?;
        let kind = decode_kind(bytes[20])?;
        if bytes[21] != 0 {
            return invalid("header", "reserved bytes are nonzero");
        }
        let database_id_length = read_u16(bytes, 22) as usize;
        if database_id_length == 0 || database_id_length > 128 {
            return invalid("header", "invalid database identity length");
        }
        require_zero(&bytes[72 + database_id_length..], "header")?;
        let database_id =
            std::str::from_utf8(&bytes[72..72 + database_id_length]).map_err(|_| {
                FormatError::InvalidPackBytes {
                    section: "header",
                    reason: "database identity is not UTF-8",
                }
            })?;
        let header = Self {
            database_id: DatabaseId::parse(database_id)?,
            generation: Generation::from_bytes(bytes[24..40].try_into().unwrap())?,
            kind,
            history,
            page_size,
            min_commit_seq: CommitSeq::new(read_u64(bytes, 40)),
            max_commit_seq: CommitSeq::new(read_u64(bytes, 48)),
            page_version_count: read_u64(bytes, 56),
            commit_count: read_u32(bytes, 64),
            chunk_count: read_u32(bytes, 68),
        };
        header.validate()?;
        Ok(header)
    }

    fn encode(&self) -> [u8; PACK_HEADER_SIZE_V1] {
        let mut bytes = [0; PACK_HEADER_SIZE_V1];
        bytes[..8].copy_from_slice(PACK_MAGIC_V1);
        bytes[8..10].copy_from_slice(&(FORMAT_VERSION_V1 as u16).to_be_bytes());
        bytes[10..12].copy_from_slice(&(PACK_HEADER_SIZE_V1 as u16).to_be_bytes());
        bytes[12..16].copy_from_slice(&self.history.flags().to_be_bytes());
        bytes[16..20].copy_from_slice(&self.page_size.to_be_bytes());
        bytes[20] = encode_kind(self.kind);
        bytes[22..24].copy_from_slice(&(self.database_id.as_str().len() as u16).to_be_bytes());
        bytes[24..40].copy_from_slice(self.generation.as_bytes());
        bytes[40..48].copy_from_slice(&self.min_commit_seq.get().to_be_bytes());
        bytes[48..56].copy_from_slice(&self.max_commit_seq.get().to_be_bytes());
        bytes[56..64].copy_from_slice(&self.page_version_count.to_be_bytes());
        bytes[64..68].copy_from_slice(&self.commit_count.to_be_bytes());
        bytes[68..72].copy_from_slice(&self.chunk_count.to_be_bytes());
        let identity = self.database_id.as_str().as_bytes();
        bytes[72..72 + identity.len()].copy_from_slice(identity);
        bytes
    }

    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)?;
        if self.min_commit_seq > self.max_commit_seq
            || self.page_version_count == 0
            || self.commit_count == 0
            || self.chunk_count == 0
        {
            return invalid("header", "invalid counts or commit range");
        }
        if self.kind == PackKindV1::Base
            && (self.min_commit_seq != self.max_commit_seq || self.commit_count != 1)
        {
            return invalid("header", "a base pack must contain one commit");
        }
        Ok(())
    }

    /// Returns the database identity.
    pub fn database_id(&self) -> &DatabaseId {
        &self.database_id
    }

    /// Returns the database generation.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Returns the pack role.
    pub const fn kind(&self) -> PackKindV1 {
        self.kind
    }

    /// Returns the page-history policy.
    pub const fn history(&self) -> PackHistoryV1 {
        self.history
    }

    /// Returns the SQLite page size.
    pub const fn page_size(&self) -> u32 {
        self.page_size
    }

    /// Returns the first represented commit.
    pub const fn min_commit_seq(&self) -> CommitSeq {
        self.min_commit_seq
    }

    /// Returns the last represented commit.
    pub const fn max_commit_seq(&self) -> CommitSeq {
        self.max_commit_seq
    }

    /// Returns the number of stored page versions.
    pub const fn page_version_count(&self) -> u64 {
        self.page_version_count
    }

    /// Returns the number of commits.
    pub const fn commit_count(&self) -> u32 {
        self.commit_count
    }

    /// Returns the number of compressed chunks.
    pub const fn chunk_count(&self) -> u32 {
        self.chunk_count
    }
}

/// Footer-first range map and authentication root for a pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackFooterV1 {
    object_size: u64,
    database_id_sha256: Sha256Hash,
    generation: Generation,
    page_size: u32,
    kind: PackKindV1,
    history: PackHistoryV1,
    page_index_range: ByteRangeV1,
    commit_directory_range: ByteRangeV1,
    chunk_directory_range: ByteRangeV1,
    min_commit_seq: CommitSeq,
    max_commit_seq: CommitSeq,
    page_version_count: u64,
    commit_count: u32,
    chunk_count: u32,
    header_sha256: Sha256Hash,
    index_sha256: Sha256Hash,
    root_sha256: Sha256Hash,
}

impl PackFooterV1 {
    /// Returns the trailer range for an object of the given size.
    pub fn trailer_range(object_size: u64) -> Result<ByteRangeV1> {
        validate_object_size(object_size)?;
        ByteRangeV1::new(
            object_size - PACK_TRAILER_SIZE_V1 as u64,
            PACK_TRAILER_SIZE_V1 as u64,
        )
    }

    /// Decodes an exact trailer range without matching a manifest reference.
    pub fn decode_unverified(object_size: u64, bytes: &[u8]) -> Result<Self> {
        validate_object_size(object_size)?;
        if bytes.len() != PACK_TRAILER_SIZE_V1 {
            return Err(FormatError::TruncatedPack {
                section: "trailer",
                expected: PACK_TRAILER_SIZE_V1,
                actual: bytes.len(),
            });
        }
        if &bytes[..8] != PACK_TRAILER_MAGIC_V1 {
            return invalid("trailer", "bad magic");
        }
        check_version(read_u16(bytes, 8), "pack")?;
        if read_u16(bytes, 10) as usize != PACK_TRAILER_SIZE_V1 {
            return invalid("trailer", "invalid fixed-trailer size");
        }
        let history = PackHistoryV1::from_flags(read_u32(bytes, 12))?;
        let page_size = read_u32(bytes, 16);
        validate_page_size(page_size)?;
        let kind = decode_kind(bytes[20])?;
        require_zero(&bytes[21..24], "trailer")?;
        if read_u64(bytes, 24) != object_size {
            return invalid("trailer", "object size does not match the range source");
        }
        let page_index_range = range(read_u64(bytes, 32), read_u64(bytes, 40), "page index")?;
        let commit_directory_range =
            range(read_u64(bytes, 48), read_u64(bytes, 56), "commit directory")?;
        let chunk_directory_range =
            range(read_u64(bytes, 64), read_u64(bytes, 72), "chunk directory")?;
        let trailer_offset = object_size - PACK_TRAILER_SIZE_V1 as u64;
        if page_index_range.offset() <= PACK_HEADER_SIZE_V1 as u64
            || page_index_range.end() != commit_directory_range.offset()
            || commit_directory_range.end() != chunk_directory_range.offset()
            || chunk_directory_range.end() != trailer_offset
        {
            return invalid("trailer", "index ranges are not contiguous");
        }
        let index_length = chunk_directory_range
            .end()
            .checked_sub(page_index_range.offset())
            .ok_or(FormatError::InvalidPackBytes {
                section: "trailer",
                reason: "index range underflow",
            })?;
        if index_length > MAX_INDEX_BYTES_V1 {
            return Err(FormatError::PackLimitExceeded {
                resource: "index",
                actual: index_length,
                maximum: MAX_INDEX_BYTES_V1,
            });
        }

        let footer = Self {
            object_size,
            database_id_sha256: read_hash(bytes, 224),
            generation: Generation::from_bytes(bytes[208..224].try_into().unwrap())?,
            page_size,
            kind,
            history,
            page_index_range,
            commit_directory_range,
            chunk_directory_range,
            min_commit_seq: CommitSeq::new(read_u64(bytes, 80)),
            max_commit_seq: CommitSeq::new(read_u64(bytes, 88)),
            page_version_count: read_u64(bytes, 96),
            commit_count: read_u32(bytes, 104),
            chunk_count: read_u32(bytes, 108),
            header_sha256: read_hash(bytes, 112),
            index_sha256: read_hash(bytes, 144),
            root_sha256: read_hash(bytes, 176),
        };
        footer.validate()?;
        if calculate_root(&bytes[..176], &bytes[208..]) != footer.root_sha256 {
            return Err(FormatError::HashMismatch {
                object: "pack root",
            });
        }
        Ok(footer)
    }

    /// Decodes a trailer and matches its range contract to a manifest pack.
    pub fn decode_for_ref(
        object_size: u64,
        bytes: &[u8],
        reference: &PackRefV1,
    ) -> Result<VerifiedPackFooterV1> {
        let footer = Self::decode_unverified(object_size, bytes)?;
        footer.verify_reference(reference)?;
        Ok(VerifiedPackFooterV1 {
            footer,
            reference: reference.clone(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn encode(
        object_size: u64,
        header: &PackHeaderV1,
        page_index_range: ByteRangeV1,
        commit_directory_range: ByteRangeV1,
        chunk_directory_range: ByteRangeV1,
        header_sha256: Sha256Hash,
        index_sha256: Sha256Hash,
    ) -> ([u8; PACK_TRAILER_SIZE_V1], Sha256Hash) {
        let mut bytes = [0; PACK_TRAILER_SIZE_V1];
        bytes[..8].copy_from_slice(PACK_TRAILER_MAGIC_V1);
        bytes[8..10].copy_from_slice(&(FORMAT_VERSION_V1 as u16).to_be_bytes());
        bytes[10..12].copy_from_slice(&(PACK_TRAILER_SIZE_V1 as u16).to_be_bytes());
        bytes[12..16].copy_from_slice(&header.history.flags().to_be_bytes());
        bytes[16..20].copy_from_slice(&header.page_size.to_be_bytes());
        bytes[20] = encode_kind(header.kind);
        bytes[24..32].copy_from_slice(&object_size.to_be_bytes());
        put_range(&mut bytes, 32, page_index_range);
        put_range(&mut bytes, 48, commit_directory_range);
        put_range(&mut bytes, 64, chunk_directory_range);
        bytes[80..88].copy_from_slice(&header.min_commit_seq.get().to_be_bytes());
        bytes[88..96].copy_from_slice(&header.max_commit_seq.get().to_be_bytes());
        bytes[96..104].copy_from_slice(&header.page_version_count.to_be_bytes());
        bytes[104..108].copy_from_slice(&header.commit_count.to_be_bytes());
        bytes[108..112].copy_from_slice(&header.chunk_count.to_be_bytes());
        bytes[112..144].copy_from_slice(header_sha256.as_bytes());
        bytes[144..176].copy_from_slice(index_sha256.as_bytes());
        bytes[208..224].copy_from_slice(header.generation.as_bytes());
        bytes[224..256]
            .copy_from_slice(Sha256Hash::digest(header.database_id.as_str().as_bytes()).as_bytes());
        let root = calculate_root(&bytes[..176], &bytes[208..]);
        bytes[176..208].copy_from_slice(root.as_bytes());
        (bytes, root)
    }

    fn validate(&self) -> Result<()> {
        if self.min_commit_seq > self.max_commit_seq
            || self.page_version_count == 0
            || self.commit_count == 0
            || self.chunk_count == 0
        {
            return invalid("trailer", "invalid counts or commit range");
        }
        if self.kind == PackKindV1::Base
            && (self.min_commit_seq != self.max_commit_seq || self.commit_count != 1)
        {
            return invalid("trailer", "a base pack must contain one commit");
        }
        Ok(())
    }

    /// Verifies the authenticated root recorded by a manifest.
    pub fn verify_root(&self, expected: Sha256Hash) -> Result<()> {
        if self.root_sha256 != expected {
            return Err(FormatError::HashMismatch {
                object: "pack root",
            });
        }
        Ok(())
    }

    /// Matches footer-first metadata to an authenticated manifest reference.
    pub fn verify_reference(&self, reference: &PackRefV1) -> Result<()> {
        reference.validate()?;
        self.verify_root(reference.root_sha256())?;
        if self.object_size != reference.size_bytes()
            || self.database_id_sha256
                != Sha256Hash::digest(reference.database_id().as_str().as_bytes())
            || self.generation != reference.generation()
            || self.kind != reference.kind()
            || self.min_commit_seq != reference.min_commit_seq()
            || self.max_commit_seq != reference.max_commit_seq()
            || self.page_version_count != reference.page_version_count()
            || self.index_range() != reference.index_range()
        {
            return Err(FormatError::LineageMismatch {
                field: "pack trailer",
            });
        }
        Ok(())
    }

    /// Returns the complete object size.
    pub const fn object_size(&self) -> u64 {
        self.object_size
    }

    /// Returns the database-identity digest committed by the root.
    pub const fn database_id_sha256(&self) -> Sha256Hash {
        self.database_id_sha256
    }

    /// Returns the database generation.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Returns the SQLite page size.
    pub const fn page_size(&self) -> u32 {
        self.page_size
    }

    /// Returns the pack role.
    pub const fn kind(&self) -> PackKindV1 {
        self.kind
    }

    /// Returns the page-history policy.
    pub const fn history(&self) -> PackHistoryV1 {
        self.history
    }

    /// Returns the combined range for all three directories.
    pub fn index_range(&self) -> ByteRangeV1 {
        ByteRangeV1::new(
            self.page_index_range.offset(),
            self.chunk_directory_range.end() - self.page_index_range.offset(),
        )
        .expect("validated directory ranges form a nonempty index")
    }

    /// Returns the page-version index range.
    pub const fn page_index_range(&self) -> ByteRangeV1 {
        self.page_index_range
    }

    /// Returns the commit-directory range.
    pub const fn commit_directory_range(&self) -> ByteRangeV1 {
        self.commit_directory_range
    }

    /// Returns the chunk-directory range.
    pub const fn chunk_directory_range(&self) -> ByteRangeV1 {
        self.chunk_directory_range
    }

    /// Returns the first represented commit.
    pub const fn min_commit_seq(&self) -> CommitSeq {
        self.min_commit_seq
    }

    /// Returns the last represented commit.
    pub const fn max_commit_seq(&self) -> CommitSeq {
        self.max_commit_seq
    }

    /// Returns the number of stored page versions.
    pub const fn page_version_count(&self) -> u64 {
        self.page_version_count
    }

    /// Returns the number of commits.
    pub const fn commit_count(&self) -> u32 {
        self.commit_count
    }

    /// Returns the number of compressed chunks.
    pub const fn chunk_count(&self) -> u32 {
        self.chunk_count
    }

    /// Returns the fixed-header hash.
    pub const fn header_sha256(&self) -> Sha256Hash {
        self.header_sha256
    }

    /// Returns the combined-index hash.
    pub const fn index_sha256(&self) -> Sha256Hash {
        self.index_sha256
    }

    /// Returns the root covering header, directory, and chunk digests.
    pub const fn root_sha256(&self) -> Sha256Hash {
        self.root_sha256
    }
}

/// A footer matched to one concrete manifest pack reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPackFooterV1 {
    footer: PackFooterV1,
    reference: PackRefV1,
}

impl VerifiedPackFooterV1 {
    /// Returns the footer metadata authenticated by the matched reference.
    pub const fn footer(&self) -> &PackFooterV1 {
        &self.footer
    }

    /// Returns the manifest reference used as the trust anchor.
    pub const fn reference(&self) -> &PackRefV1 {
        &self.reference
    }

    /// Returns the exact authenticated range that must be fetched next.
    pub fn index_range(&self) -> ByteRangeV1 {
        self.footer.index_range()
    }

    /// Consumes the verified footer and binds its authenticated index bytes.
    pub fn decode_index(self, bytes: &[u8]) -> Result<VerifiedPackLayoutV1> {
        let index = PackIndexV1::decode_unverified(&self.footer, bytes)?;
        validate_index_reference(&index, &self.reference)?;
        Ok(VerifiedPackLayoutV1 {
            footer: self.footer,
            index,
            reference: self.reference,
        })
    }
}

/// A manifest-bound footer and index that can safely verify exact chunk reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPackLayoutV1 {
    footer: PackFooterV1,
    index: PackIndexV1,
    reference: PackRefV1,
}

impl VerifiedPackLayoutV1 {
    /// Returns the authenticated footer.
    pub const fn footer(&self) -> &PackFooterV1 {
        &self.footer
    }

    /// Returns the authenticated and manifest-bound index.
    pub const fn index(&self) -> &PackIndexV1 {
        &self.index
    }

    /// Returns the manifest reference used as the trust anchor.
    pub const fn reference(&self) -> &PackRefV1 {
        &self.reference
    }

    /// Returns the exact compressed range for a chunk identifier.
    pub fn chunk_range(&self, chunk_id: u32) -> Result<ByteRangeV1> {
        self.index
            .chunk(chunk_id)
            .map(|chunk| chunk.compressed_range())
            .ok_or(FormatError::InvalidPackBytes {
                section: "chunk",
                reason: "unknown chunk identifier",
            })
    }

    /// Verifies and decodes one exact compressed chunk range.
    pub fn decode_chunk(&self, chunk_id: u32, compressed: &[u8]) -> Result<DecodedChunkV1> {
        decode_pack_chunk_v1(&self.footer, &self.index, chunk_id, compressed)
    }

    /// Verifies a chunk but materializes only the indexed page record requested by the caller.
    pub fn decode_page(
        &self,
        entry: PageVersionEntryV1,
        compressed: &[u8],
    ) -> Result<DecodedPageV1> {
        let indexed = self
            .index
            .entry_by_record_index(entry.record_index())
            .filter(|indexed| **indexed == entry)
            .ok_or(FormatError::InvalidPackBytes {
                section: "record",
                reason: "page entry does not belong to this pack layout",
            })?;
        let descriptor =
            self.index
                .chunk(indexed.chunk_id())
                .ok_or(FormatError::InvalidPackBytes {
                    section: "chunk",
                    reason: "unknown chunk identifier",
                })?;
        let decoded = decode_chunk_bytes(
            descriptor.compressed_range(),
            descriptor.sha256(),
            descriptor.codec(),
            descriptor.uncompressed_size(),
            compressed,
        )?;
        let record_size = PACK_RECORD_HEADER_SIZE_V1 + self.footer.page_size() as usize;
        let expected_decoded = decoded_chunk_size(descriptor, record_size)?;
        if decoded.len() != expected_decoded {
            return Err(FormatError::ChunkSizeMismatch);
        }
        let record_offset = indexed.record_offset() as usize;
        let record_end =
            record_offset
                .checked_add(record_size)
                .ok_or(FormatError::InvalidPackBytes {
                    section: "record",
                    reason: "record bounds overflow",
                })?;
        let record = decoded
            .get(record_offset..record_end)
            .ok_or(FormatError::TruncatedPack {
                section: "record",
                expected: record_end,
                actual: decoded.len(),
            })?;
        decode_indexed_page(&self.index, indexed, record)
    }
}

/// A verified record decoded from one compressed chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedPageV1 {
    commit_seq: CommitSeq,
    frame_number: u64,
    page_number: u32,
    database_size_pages: u32,
    bytes: Vec<u8>,
}

impl DecodedPageV1 {
    /// Returns the containing commit.
    pub const fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the WAL frame number or snapshot ordinal.
    pub const fn frame_number(&self) -> u64 {
        self.frame_number
    }

    /// Returns the 1-based SQLite page number.
    pub const fn page_number(&self) -> u32 {
        self.page_number
    }

    /// Returns the database size after the commit.
    pub const fn database_size_pages(&self) -> u32 {
        self.database_size_pages
    }

    /// Returns the verified page bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consumes the record and returns its page bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

/// Verified records decoded from one exact compressed range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedChunkV1 {
    chunk_id: u32,
    pages: Vec<DecodedPageV1>,
}

impl DecodedChunkV1 {
    /// Returns the chunk identifier.
    pub const fn chunk_id(&self) -> u32 {
        self.chunk_id
    }

    /// Returns records in pack order.
    pub fn pages(&self) -> &[DecodedPageV1] {
        &self.pages
    }
}

/// A newly encoded immutable pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedPackV1 {
    bytes: Vec<u8>,
    sha256: Sha256Hash,
    header: PackHeaderV1,
    footer: PackFooterV1,
    index: PackIndexV1,
}

impl EncodedPackV1 {
    /// Returns the complete pack bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns the content hash of the complete bytes.
    pub const fn sha256(&self) -> Sha256Hash {
        self.sha256
    }

    /// Returns the fixed header.
    pub fn header(&self) -> &PackHeaderV1 {
        &self.header
    }

    /// Returns the parsed trailer.
    pub fn footer(&self) -> &PackFooterV1 {
        &self.footer
    }

    /// Returns the verified directories.
    pub fn index(&self) -> &PackIndexV1 {
        &self.index
    }

    /// Builds the corresponding immutable manifest reference.
    pub fn pack_ref(&self) -> Result<PackRefV1> {
        let minimum = self
            .index
            .page_versions()
            .first()
            .expect("encoded packs have records")
            .page_number();
        let maximum = self
            .index
            .page_versions()
            .last()
            .expect("encoded packs have records")
            .page_number();
        PackRefV1::new(PackRefV1Params {
            database_id: self.header.database_id.clone(),
            generation: self.header.generation,
            kind: self.header.kind,
            min_commit_seq: self.header.min_commit_seq,
            max_commit_seq: self.header.max_commit_seq,
            object_key: ObjectKey::pack(&self.header.database_id, self.sha256),
            sha256: self.sha256,
            root_sha256: self.footer.root_sha256,
            size_bytes: self.footer.object_size,
            index_range: self.footer.index_range(),
            min_page_number: minimum,
            max_page_number: maximum,
            page_version_count: self.header.page_version_count,
        })
    }

    /// Builds a direct locator for the newest page-one version in this pack.
    pub fn page_one_locator(&self) -> Result<PageLocatorV1> {
        let entry = self.index.find_page(1, self.header.max_commit_seq).ok_or(
            FormatError::InvalidPack {
                reason: "pack does not contain page one",
            },
        )?;
        let chunk = self
            .index
            .chunk(entry.chunk_id())
            .expect("validated page locators reference a chunk");
        PageLocatorV1::new(
            self.sha256,
            entry.commit_seq(),
            chunk.compressed_range(),
            chunk.sha256(),
            chunk.uncompressed_size(),
            entry.page_offset(),
        )
    }

    /// Consumes the pack into complete bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

/// A fully decoded and internally verified pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedPackV1 {
    sha256: Sha256Hash,
    header: PackHeaderV1,
    footer: PackFooterV1,
    index: PackIndexV1,
    commits: Vec<DecodedPackCommitV1>,
}

impl DecodedPackV1 {
    /// Returns the content hash of the complete bytes.
    pub const fn sha256(&self) -> Sha256Hash {
        self.sha256
    }

    /// Returns the fixed header.
    pub fn header(&self) -> &PackHeaderV1 {
        &self.header
    }

    /// Returns the parsed trailer.
    pub fn footer(&self) -> &PackFooterV1 {
        &self.footer
    }

    /// Returns the verified directories.
    pub fn index(&self) -> &PackIndexV1 {
        &self.index
    }

    /// Returns commits and stored page versions in source order.
    pub fn commits(&self) -> &[DecodedPackCommitV1] {
        &self.commits
    }
}

/// One decoded commit, including source metadata and retained stored pages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedPackCommitV1 {
    commit_seq: CommitSeq,
    database_size_pages: u32,
    first_frame_number: u64,
    last_frame_number: u64,
    stored_pages: Vec<DecodedPageV1>,
}

impl DecodedPackCommitV1 {
    /// Returns the remote commit sequence.
    pub const fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the database size after this commit.
    pub const fn database_size_pages(&self) -> u32 {
        self.database_size_pages
    }

    /// Returns the first source frame or snapshot ordinal.
    pub const fn first_frame_number(&self) -> u64 {
        self.first_frame_number
    }

    /// Returns the final source frame or snapshot ordinal.
    pub const fn last_frame_number(&self) -> u64 {
        self.last_frame_number
    }

    /// Returns the page records retained by the pack history policy.
    pub fn stored_pages(&self) -> &[DecodedPageV1] {
        &self.stored_pages
    }
}

struct StoredRecord {
    commit_index: usize,
    commit_seq: CommitSeq,
    database_size_pages: u32,
    page: PackPageV1,
}

struct SourceCommit {
    commit_seq: CommitSeq,
    database_size_pages: u32,
    first_frame_number: u64,
    last_frame_number: u64,
}

/// Encodes a bounded, endian-stable v1 pack.
pub fn encode_pack_v1(params: PackV1Params) -> Result<EncodedPackV1> {
    validate_page_size(params.page_size)?;
    let _ = PackOptionsV1::new(params.options.chunk_target_bytes)?;
    if params.commits.is_empty() {
        return invalid("commit directory", "pack has no commits");
    }
    if params.kind == PackKindV1::Base && params.commits.len() != 1 {
        return invalid("commit directory", "a base pack must contain one commit");
    }

    let mut records = Vec::new();
    let mut source_commits = Vec::with_capacity(params.commits.len());
    let mut previous_commit = None;
    let mut previous_frame = None;
    for (commit_index, commit) in params.commits.into_iter().enumerate() {
        if let Some(previous) = previous_commit {
            if commit.commit_seq == previous {
                return Err(FormatError::DuplicateCommit {
                    commit_seq: commit.commit_seq.get(),
                });
            }
            if commit.commit_seq < previous {
                return invalid("commit directory", "commit sequences are not increasing");
            }
        }
        previous_commit = Some(commit.commit_seq);
        if commit.database_size_pages == 0 || commit.pages.is_empty() {
            return invalid("commit directory", "invalid source commit");
        }

        let first_frame_number = commit.pages[0].frame_number;
        let last_frame_number = commit.pages.last().unwrap().frame_number;
        for page in commit.pages {
            if page.page_number == 0
                || page.page_number > commit.database_size_pages
                || page.bytes.len() != params.page_size as usize
            {
                return invalid("record", "page number or byte length is invalid");
            }
            if previous_frame.is_some_and(|previous| page.frame_number <= previous) {
                return invalid("record", "frame numbers are not strictly increasing");
            }
            previous_frame = Some(page.frame_number);
            records.push(StoredRecord {
                commit_index,
                commit_seq: commit.commit_seq,
                database_size_pages: commit.database_size_pages,
                page,
            });
        }
        source_commits.push(SourceCommit {
            commit_seq: commit.commit_seq,
            database_size_pages: commit.database_size_pages,
            first_frame_number,
            last_frame_number,
        });
    }

    if params.kind == PackKindV1::Base {
        validate_base_snapshot(&source_commits[0], &records)?;
    }

    if params.options.history == PackHistoryV1::Collapse {
        let mut latest = BTreeMap::new();
        for (index, record) in records.iter().enumerate() {
            latest.insert(record.page.page_number, index);
        }
        records = records
            .into_iter()
            .enumerate()
            .filter_map(|(index, record)| {
                (latest[&record.page.page_number] == index).then_some(record)
            })
            .collect();
    }
    if records.is_empty() {
        return invalid("record", "pack has no stored page versions");
    }

    let record_size = PACK_RECORD_HEADER_SIZE_V1 + params.page_size as usize;
    let raw_size = (records.len() as u64)
        .checked_mul(record_size as u64)
        .ok_or(FormatError::PackLimitExceeded {
            resource: "decoded pack",
            actual: u64::MAX,
            maximum: MAX_PACK_UNCOMPRESSED_BYTES_V1,
        })?;
    if raw_size > MAX_PACK_UNCOMPRESSED_BYTES_V1 {
        return Err(FormatError::PackLimitExceeded {
            resource: "decoded pack",
            actual: raw_size,
            maximum: MAX_PACK_UNCOMPRESSED_BYTES_V1,
        });
    }

    let commit_count =
        u32::try_from(source_commits.len()).map_err(|_| FormatError::PackLimitExceeded {
            resource: "commit count",
            actual: source_commits.len() as u64,
            maximum: u64::from(u32::MAX),
        })?;
    let page_version_count = records.len() as u64;
    let mut commit_entries = Vec::with_capacity(source_commits.len());
    let mut first_record_index = 0u64;
    for (commit_index, commit) in source_commits.iter().enumerate() {
        let count = records
            .iter()
            .filter(|record| record.commit_index == commit_index)
            .count();
        let count = u32::try_from(count).map_err(|_| FormatError::PackLimitExceeded {
            resource: "commit record count",
            actual: count as u64,
            maximum: u64::from(u32::MAX),
        })?;
        commit_entries.push(CommitDirectoryEntryV1::new(
            commit.commit_seq,
            commit.first_frame_number,
            commit.last_frame_number,
            first_record_index,
            count,
            commit.database_size_pages,
        ));
        first_record_index += u64::from(count);
    }

    let records_per_chunk = (params.options.chunk_target_bytes as usize / record_size).max(1);
    let codec = ChunkCodecV1::Lz4Frame;
    let mut payload = Vec::new();
    let mut page_entries = Vec::with_capacity(records.len());
    let mut chunk_entries = Vec::new();
    for (chunk_index, chunk_records) in records.chunks(records_per_chunk).enumerate() {
        let chunk_id = u32::try_from(chunk_index).map_err(|_| FormatError::PackLimitExceeded {
            resource: "chunk count",
            actual: chunk_index as u64,
            maximum: u64::from(u32::MAX),
        })?;
        let first_pack_record = page_entries.len() as u64;
        let mut decoded = Vec::with_capacity(chunk_records.len() * record_size);
        for record in chunk_records {
            let record_offset =
                u32::try_from(decoded.len()).map_err(|_| FormatError::PackLimitExceeded {
                    resource: "decoded chunk",
                    actual: decoded.len() as u64,
                    maximum: u64::from(MAX_CHUNK_UNCOMPRESSED_BYTES_V1),
                })?;
            decoded.extend_from_slice(&record.commit_seq.get().to_be_bytes());
            decoded.extend_from_slice(&record.page.frame_number.to_be_bytes());
            decoded.extend_from_slice(&record.page.page_number.to_be_bytes());
            decoded.extend_from_slice(&record.database_size_pages.to_be_bytes());
            decoded.extend_from_slice(&[0; 8]);
            decoded.extend_from_slice(&record.page.bytes);
            page_entries.push(PageVersionEntryV1::new(
                record.page.page_number,
                chunk_id,
                record.commit_seq,
                record.page.frame_number,
                record_offset,
                page_entries.len() as u64,
            ));
        }
        if decoded.len() > MAX_CHUNK_UNCOMPRESSED_BYTES_V1 as usize {
            return Err(FormatError::PackLimitExceeded {
                resource: "decoded chunk",
                actual: decoded.len() as u64,
                maximum: u64::from(MAX_CHUNK_UNCOMPRESSED_BYTES_V1),
            });
        }
        let compressed = compress(codec, &decoded)?;
        if compressed.len() as u64 > MAX_CHUNK_COMPRESSED_BYTES_V1 {
            return Err(FormatError::PackLimitExceeded {
                resource: "compressed chunk",
                actual: compressed.len() as u64,
                maximum: MAX_CHUNK_COMPRESSED_BYTES_V1,
            });
        }
        let compressed_offset = (PACK_HEADER_SIZE_V1 as u64)
            .checked_add(payload.len() as u64)
            .ok_or(FormatError::InvalidRange {
                field: "compressed chunk",
            })?;
        let compressed_range = ByteRangeV1::new(compressed_offset, compressed.len() as u64)?;
        let first_commit_seq = chunk_records.first().unwrap().commit_seq;
        let last_commit_seq = chunk_records.last().unwrap().commit_seq;
        chunk_entries.push(ChunkDescriptorV1::new(
            chunk_id,
            codec,
            compressed_range,
            decoded.len() as u32,
            chunk_records.len() as u32,
            first_pack_record,
            first_commit_seq,
            last_commit_seq,
            Sha256Hash::digest(&compressed),
        ));
        payload.extend_from_slice(&compressed);
        enforce_pack_limit(PACK_HEADER_SIZE_V1 as u64 + payload.len() as u64)?;
    }

    page_entries.sort_by_key(|entry| {
        (
            entry.page_number(),
            entry.commit_seq(),
            entry.frame_number(),
        )
    });
    let source_index = PackIndexV1::from_parts(page_entries, commit_entries, chunk_entries);
    let sections = encode_sections(&source_index)?;
    let page_index_offset = PACK_HEADER_SIZE_V1 as u64 + payload.len() as u64;
    let page_index_range =
        ByteRangeV1::new(page_index_offset, sections.page_versions.len() as u64)?;
    let commit_directory_range =
        ByteRangeV1::new(page_index_range.end(), sections.commits.len() as u64)?;
    let chunk_directory_range =
        ByteRangeV1::new(commit_directory_range.end(), sections.chunks.len() as u64)?;
    let index_length = chunk_directory_range.end() - page_index_range.offset();
    if index_length > MAX_INDEX_BYTES_V1 {
        return Err(FormatError::PackLimitExceeded {
            resource: "index",
            actual: index_length,
            maximum: MAX_INDEX_BYTES_V1,
        });
    }

    let chunk_count =
        u32::try_from(source_index.chunks().len()).map_err(|_| FormatError::PackLimitExceeded {
            resource: "chunk count",
            actual: source_index.chunks().len() as u64,
            maximum: u64::from(u32::MAX),
        })?;
    let header = PackHeaderV1 {
        database_id: params.database_id,
        generation: params.generation,
        kind: params.kind,
        history: params.options.history,
        page_size: params.page_size,
        min_commit_seq: source_commits.first().unwrap().commit_seq,
        max_commit_seq: source_commits.last().unwrap().commit_seq,
        page_version_count,
        commit_count,
        chunk_count,
    };
    header.validate()?;
    let header_bytes = header.encode();
    let header_sha256 = Sha256Hash::digest(&header_bytes);
    let mut combined_index = Vec::with_capacity(index_length as usize);
    combined_index.extend_from_slice(&sections.page_versions);
    combined_index.extend_from_slice(&sections.commits);
    combined_index.extend_from_slice(&sections.chunks);
    let index_sha256 = Sha256Hash::digest(&combined_index);
    let object_size = chunk_directory_range
        .end()
        .checked_add(PACK_TRAILER_SIZE_V1 as u64)
        .ok_or(FormatError::InvalidRange { field: "pack" })?;
    enforce_pack_limit(object_size)?;
    let (footer_bytes, _) = PackFooterV1::encode(
        object_size,
        &header,
        page_index_range,
        commit_directory_range,
        chunk_directory_range,
        header_sha256,
        index_sha256,
    );

    let mut bytes = Vec::with_capacity(object_size as usize);
    bytes.extend_from_slice(&header_bytes);
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&combined_index);
    bytes.extend_from_slice(&footer_bytes);
    let footer = PackFooterV1::decode_unverified(object_size, &footer_bytes)?;
    let index = PackIndexV1::decode_unverified(&footer, &combined_index)?;
    Ok(EncodedPackV1 {
        sha256: Sha256Hash::digest(&bytes),
        bytes,
        header,
        footer,
        index,
    })
}

fn decode_pack_chunk_v1(
    footer: &PackFooterV1,
    index: &PackIndexV1,
    chunk_id: u32,
    compressed: &[u8],
) -> Result<DecodedChunkV1> {
    let descriptor = index.chunk(chunk_id).ok_or(FormatError::InvalidPackBytes {
        section: "chunk",
        reason: "unknown chunk identifier",
    })?;
    let decoded = decode_chunk_bytes(
        descriptor.compressed_range(),
        descriptor.sha256(),
        descriptor.codec(),
        descriptor.uncompressed_size(),
        compressed,
    )?;

    let record_size = PACK_RECORD_HEADER_SIZE_V1 + footer.page_size() as usize;
    let expected_decoded = decoded_chunk_size(descriptor, record_size)?;
    if decoded.len() != expected_decoded {
        return Err(FormatError::ChunkSizeMismatch);
    }

    let mut pages = Vec::with_capacity(descriptor.record_count() as usize);
    for (local_index, record) in decoded.chunks_exact(record_size).enumerate() {
        let record_index = descriptor.first_record_index() + local_index as u64;
        let expected =
            index
                .entry_by_record_index(record_index)
                .ok_or(FormatError::InvalidPackBytes {
                    section: "record",
                    reason: "record has no page-index entry",
                })?;
        if expected.chunk_id() != chunk_id
            || expected.record_offset() as usize != local_index * record_size
        {
            return invalid("record", "record does not match the page index");
        }
        pages.push(decode_indexed_page(index, expected, record)?);
    }
    Ok(DecodedChunkV1 { chunk_id, pages })
}

fn decoded_chunk_size(descriptor: &ChunkDescriptorV1, record_size: usize) -> Result<usize> {
    (descriptor.record_count() as usize)
        .checked_mul(record_size)
        .ok_or(FormatError::InvalidPackBytes {
            section: "chunk",
            reason: "decoded record size overflow",
        })
}

fn decode_indexed_page(
    index: &PackIndexV1,
    expected: &PageVersionEntryV1,
    record: &[u8],
) -> Result<DecodedPageV1> {
    require_zero(&record[24..PACK_RECORD_HEADER_SIZE_V1], "record")?;
    let commit_seq = CommitSeq::new(read_u64(record, 0));
    let frame_number = read_u64(record, 8);
    let page_number = read_u32(record, 16);
    let database_size_pages = read_u32(record, 20);
    if page_number == 0 || database_size_pages == 0 || page_number > database_size_pages {
        return invalid(
            "record",
            "page number is outside the committed database size",
        );
    }
    if expected.commit_seq() != commit_seq
        || expected.frame_number() != frame_number
        || expected.page_number() != page_number
    {
        return invalid("record", "record does not match the page index");
    }
    let commit = index
        .commits()
        .binary_search_by_key(&commit_seq, |entry| entry.commit_seq())
        .ok()
        .map(|position| index.commits()[position])
        .ok_or(FormatError::InvalidPackBytes {
            section: "record",
            reason: "record has no commit-directory entry",
        })?;
    if commit.database_size_pages() != database_size_pages {
        return invalid(
            "record",
            "database size does not match the commit directory",
        );
    }
    Ok(DecodedPageV1 {
        commit_seq,
        frame_number,
        page_number,
        database_size_pages,
        bytes: record[PACK_RECORD_HEADER_SIZE_V1..].to_vec(),
    })
}

/// Verifies and decodes page one directly from its pinned manifest locator.
pub fn decode_page_one_v1(manifest: &ManifestV1, compressed: &[u8]) -> Result<DecodedPageV1> {
    manifest.validate()?;
    let locator = manifest.page_one();
    let decoded = decode_chunk_bytes(
        locator.chunk_range(),
        locator.chunk_sha256(),
        ChunkCodecV1::Lz4Frame,
        locator.chunk_uncompressed_size(),
        compressed,
    )?;

    let page_size = manifest.page_size() as usize;
    let record_size = PACK_RECORD_HEADER_SIZE_V1 + page_size;
    let page_offset = locator.page_offset() as usize;
    let record_offset = page_offset.checked_sub(PACK_RECORD_HEADER_SIZE_V1).ok_or(
        FormatError::InvalidPackBytes {
            section: "record",
            reason: "page-one offset precedes its record header",
        },
    )?;
    let record_end =
        record_offset
            .checked_add(record_size)
            .ok_or(FormatError::InvalidPackBytes {
                section: "record",
                reason: "page-one record bounds overflow",
            })?;
    if record_end > decoded.len() {
        return Err(FormatError::TruncatedPack {
            section: "record",
            expected: record_end,
            actual: decoded.len(),
        });
    }
    if decoded.len() % record_size != 0 || record_offset % record_size != 0 {
        return invalid("record", "page-one locator is not record-aligned");
    }

    let record = &decoded[record_offset..record_end];
    require_zero(&record[24..PACK_RECORD_HEADER_SIZE_V1], "record")?;
    let commit_seq = CommitSeq::new(read_u64(record, 0));
    if commit_seq != locator.commit_seq() {
        return Err(FormatError::LineageMismatch {
            field: "page-one commit sequence",
        });
    }
    let frame_number = read_u64(record, 8);
    let page_number = read_u32(record, 16);
    let database_size_pages = read_u32(record, 20);
    if page_number != 1 {
        return invalid("record", "page-one locator does not reference page one");
    }
    if database_size_pages == 0 {
        return invalid("record", "database size is zero");
    }

    Ok(DecodedPageV1 {
        commit_seq,
        frame_number,
        page_number,
        database_size_pages,
        bytes: record[PACK_RECORD_HEADER_SIZE_V1..].to_vec(),
    })
}

fn decode_chunk_bytes(
    compressed_range: ByteRangeV1,
    expected_sha256: Sha256Hash,
    codec: ChunkCodecV1,
    uncompressed_size: u32,
    compressed: &[u8],
) -> Result<Vec<u8>> {
    if compressed_range.length() > MAX_CHUNK_COMPRESSED_BYTES_V1 {
        return Err(FormatError::PackLimitExceeded {
            resource: "compressed chunk",
            actual: compressed_range.length(),
            maximum: MAX_CHUNK_COMPRESSED_BYTES_V1,
        });
    }
    let expected_length =
        usize::try_from(compressed_range.length()).map_err(|_| FormatError::PackLimitExceeded {
            resource: "compressed chunk",
            actual: compressed_range.length(),
            maximum: usize::MAX as u64,
        })?;
    if compressed.len() != expected_length {
        return Err(FormatError::TruncatedPack {
            section: "chunk",
            expected: expected_length,
            actual: compressed.len(),
        });
    }
    if Sha256Hash::digest(compressed) != expected_sha256 {
        return Err(FormatError::HashMismatch {
            object: "pack chunk",
        });
    }
    decompress_exact(
        codec,
        compressed,
        uncompressed_size,
        MAX_CHUNK_UNCOMPRESSED_BYTES_V1,
    )
}

/// Decodes and internally verifies a complete pack object.
pub fn decode_pack_v1(bytes: &[u8]) -> Result<DecodedPackV1> {
    validate_object_size(bytes.len() as u64)?;
    let trailer_offset = bytes.len() - PACK_TRAILER_SIZE_V1;
    let footer = PackFooterV1::decode_unverified(bytes.len() as u64, &bytes[trailer_offset..])?;
    let header = PackHeaderV1::decode_unverified(&bytes[..PACK_HEADER_SIZE_V1])?;
    if Sha256Hash::digest(&bytes[..PACK_HEADER_SIZE_V1]) != footer.header_sha256 {
        return Err(FormatError::HashMismatch {
            object: "pack header",
        });
    }
    validate_header_footer(&header, &footer)?;
    let index_range = footer.index_range();
    let index_bytes = checked_slice(bytes, index_range, "index")?;
    let index = PackIndexV1::decode_unverified(&footer, index_bytes)?;

    decode_pack_with_layout(bytes, header, footer, index)
}

fn decode_pack_with_layout(
    bytes: &[u8],
    header: PackHeaderV1,
    footer: PackFooterV1,
    index: PackIndexV1,
) -> Result<DecodedPackV1> {
    let mut decoded_records = Vec::with_capacity(footer.page_version_count as usize);
    for descriptor in index.chunks() {
        let compressed = checked_slice(bytes, descriptor.compressed_range(), "chunk")?;
        decoded_records
            .extend(decode_pack_chunk_v1(&footer, &index, descriptor.id(), compressed)?.pages);
    }
    if decoded_records.len() as u64 != footer.page_version_count {
        return invalid("record", "decoded record count does not match the trailer");
    }

    let mut commits = Vec::with_capacity(index.commits().len());
    let mut records = decoded_records.into_iter();
    for entry in index.commits() {
        let count = entry.record_count() as usize;
        let stored_pages: Vec<_> = records.by_ref().take(count).collect();
        if stored_pages.len() != count
            || (stored_pages.is_empty() && footer.history != PackHistoryV1::Collapse)
        {
            return invalid("commit directory", "invalid decoded commit record span");
        }
        commits.push(DecodedPackCommitV1 {
            commit_seq: entry.commit_seq(),
            database_size_pages: entry.database_size_pages(),
            first_frame_number: entry.first_frame_number(),
            last_frame_number: entry.last_frame_number(),
            stored_pages,
        });
    }
    if records.next().is_some() {
        return invalid(
            "commit directory",
            "decoded records exceed the commit directory",
        );
    }
    Ok(DecodedPackV1 {
        sha256: Sha256Hash::digest(bytes),
        header,
        footer,
        index,
        commits,
    })
}

/// Decodes a full object and matches it against its manifest reference.
pub fn decode_pack_v1_for_ref(reference: &PackRefV1, bytes: &[u8]) -> Result<DecodedPackV1> {
    reference.validate()?;
    if bytes.len() as u64 != reference.size_bytes() {
        return invalid("object", "size does not match the manifest reference");
    }
    if Sha256Hash::digest(bytes) != reference.sha256() {
        return Err(FormatError::HashMismatch { object: "pack" });
    }
    validate_object_size(bytes.len() as u64)?;
    let trailer_offset = bytes.len() - PACK_TRAILER_SIZE_V1;
    let verified_footer =
        PackFooterV1::decode_for_ref(bytes.len() as u64, &bytes[trailer_offset..], reference)?;
    let header = PackHeaderV1::decode_unverified(&bytes[..PACK_HEADER_SIZE_V1])?;
    if Sha256Hash::digest(&bytes[..PACK_HEADER_SIZE_V1]) != verified_footer.footer().header_sha256 {
        return Err(FormatError::HashMismatch {
            object: "pack header",
        });
    }
    validate_header_footer(&header, verified_footer.footer())?;
    let index_bytes = checked_slice(bytes, verified_footer.index_range(), "index")?;
    let layout = verified_footer.decode_index(index_bytes)?;
    decode_pack_with_layout(bytes, header, layout.footer, layout.index)
}

fn validate_index_reference(index: &PackIndexV1, reference: &PackRefV1) -> Result<()> {
    let minimum = index
        .page_versions()
        .first()
        .expect("validated pack indexes are nonempty")
        .page_number();
    let maximum = index
        .page_versions()
        .last()
        .expect("validated pack indexes are nonempty")
        .page_number();
    if minimum != reference.min_page_number()
        || maximum != reference.max_page_number()
        || index.page_versions().len() as u64 != reference.page_version_count()
    {
        return invalid(
            "index",
            "page summary does not match the manifest reference",
        );
    }
    Ok(())
}

fn validate_base_snapshot(commit: &SourceCommit, records: &[StoredRecord]) -> Result<()> {
    if records.len() != commit.database_size_pages as usize {
        return invalid(
            "record",
            "base pack must contain every database page exactly once",
        );
    }
    let mut page_numbers: Vec<u32> = records
        .iter()
        .map(|record| record.page.page_number)
        .collect();
    page_numbers.sort_unstable();
    if page_numbers
        .iter()
        .copied()
        .zip(1..=commit.database_size_pages)
        .any(|(actual, expected)| actual != expected)
    {
        return invalid(
            "record",
            "base pack must contain every database page exactly once",
        );
    }
    Ok(())
}

fn validate_header_footer(header: &PackHeaderV1, footer: &PackFooterV1) -> Result<()> {
    if Sha256Hash::digest(header.database_id.as_str().as_bytes()) != footer.database_id_sha256
        || header.generation != footer.generation
        || header.kind != footer.kind
        || header.history != footer.history
        || header.page_size != footer.page_size
        || header.min_commit_seq != footer.min_commit_seq
        || header.max_commit_seq != footer.max_commit_seq
        || header.page_version_count != footer.page_version_count
        || header.commit_count != footer.commit_count
        || header.chunk_count != footer.chunk_count
    {
        return invalid("trailer", "metadata does not match the fixed header");
    }
    Ok(())
}

fn validate_object_size(object_size: u64) -> Result<()> {
    let minimum = (PACK_HEADER_SIZE_V1 + PACK_TRAILER_SIZE_V1 + 1) as u64;
    if object_size < minimum {
        return Err(FormatError::TruncatedPack {
            section: "object",
            expected: minimum as usize,
            actual: object_size as usize,
        });
    }
    enforce_pack_limit(object_size)
}

fn enforce_pack_limit(size: u64) -> Result<()> {
    if size > MAX_PACK_BYTES_V1 {
        return Err(FormatError::PackLimitExceeded {
            resource: "object",
            actual: size,
            maximum: MAX_PACK_BYTES_V1,
        });
    }
    Ok(())
}

fn checked_slice<'a>(
    bytes: &'a [u8],
    range: ByteRangeV1,
    section: &'static str,
) -> Result<&'a [u8]> {
    let start = usize::try_from(range.offset())
        .map_err(|_| FormatError::InvalidRange { field: section })?;
    let end =
        usize::try_from(range.end()).map_err(|_| FormatError::InvalidRange { field: section })?;
    bytes.get(start..end).ok_or(FormatError::InvalidPackBytes {
        section,
        reason: "range falls outside the object",
    })
}

fn calculate_root(prefix: &[u8], lineage: &[u8]) -> Sha256Hash {
    let mut hasher = Sha256::new();
    hasher.update(ROOT_DOMAIN_V1);
    hasher.update(prefix);
    hasher.update(lineage);
    Sha256Hash::from_bytes(hasher.finalize().into())
}

fn range(offset: u64, length: u64, field: &'static str) -> Result<ByteRangeV1> {
    ByteRangeV1::new(offset, length).map_err(|_| FormatError::InvalidRange { field })
}

fn put_range(bytes: &mut [u8], offset: usize, range: ByteRangeV1) {
    bytes[offset..offset + 8].copy_from_slice(&range.offset().to_be_bytes());
    bytes[offset + 8..offset + 16].copy_from_slice(&range.length().to_be_bytes());
}

fn encode_kind(kind: PackKindV1) -> u8 {
    match kind {
        PackKindV1::Base => 1,
        PackKindV1::Delta => 2,
    }
}

fn decode_kind(value: u8) -> Result<PackKindV1> {
    match value {
        1 => Ok(PackKindV1::Base),
        2 => Ok(PackKindV1::Delta),
        _ => invalid("header", "unknown pack kind"),
    }
}

fn check_version(version: u16, kind: &'static str) -> Result<()> {
    if u32::from(version) != FORMAT_VERSION_V1 {
        return Err(FormatError::UnsupportedVersion {
            kind,
            found: u64::from(version),
            supported: FORMAT_VERSION_V1,
        });
    }
    Ok(())
}

fn require_zero(bytes: &[u8], section: &'static str) -> Result<()> {
    if bytes.iter().any(|byte| *byte != 0) {
        return invalid(section, "reserved bytes are nonzero");
    }
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_be_bytes(bytes[offset..offset + 2].try_into().unwrap())
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

fn read_hash(bytes: &[u8], offset: usize) -> Sha256Hash {
    Sha256Hash::from_bytes(bytes[offset..offset + 32].try_into().unwrap())
}

fn invalid<T>(section: &'static str, reason: &'static str) -> Result<T> {
    Err(FormatError::InvalidPackBytes { section, reason })
}

#[cfg(test)]
mod tests {
    use crate::format::{ManifestV1Params, Revision};

    use super::*;

    fn sample_pack() -> EncodedPackV1 {
        encode_pack_v1(PackV1Params {
            database_id: DatabaseId::parse("index-corruption").unwrap(),
            generation: Generation::from_bytes([9; 16]).unwrap(),
            kind: PackKindV1::Base,
            page_size: 512,
            commits: vec![PackCommitV1::new(
                CommitSeq::new(1),
                2,
                vec![
                    PackPageV1::new(1, 1, vec![1; 512]).unwrap(),
                    PackPageV1::new(2, 2, vec![2; 512]).unwrap(),
                ],
            )
            .unwrap()],
            options: PackOptionsV1::default(),
        })
        .unwrap()
    }

    #[test]
    fn source_commit_rejects_pages_beyond_its_database_size() {
        assert!(matches!(
            PackCommitV1::new(
                CommitSeq::new(1),
                1,
                vec![PackPageV1::new(1, 2, vec![0; 512]).unwrap()],
            ),
            Err(FormatError::InvalidPackBytes {
                section: "record",
                reason: "page number exceeds the committed database size",
            })
        ));
    }

    fn sample_manifest(pack: &EncodedPackV1, page_one: PageLocatorV1) -> ManifestV1 {
        let base_pack = pack.pack_ref().unwrap();
        ManifestV1::new(ManifestV1Params {
            database_id: base_pack.database_id().clone(),
            generation: base_pack.generation(),
            revision: Revision::new(1),
            commit_seq: base_pack.max_commit_seq(),
            page_size: pack.header().page_size(),
            database_size_pages: 2,
            base_pack,
            delta_packs: Vec::new(),
            page_one,
        })
        .unwrap()
    }

    fn page_one_chunk(pack: &EncodedPackV1) -> (PageLocatorV1, Vec<u8>) {
        let locator = pack.page_one_locator().unwrap();
        let compressed = checked_slice(pack.bytes(), locator.chunk_range(), "chunk")
            .unwrap()
            .to_vec();
        (locator, compressed)
    }

    fn decoded_page_one_chunk(pack: &EncodedPackV1) -> (PageLocatorV1, Vec<u8>) {
        let (locator, compressed) = page_one_chunk(pack);
        let decoded = decompress_exact(
            ChunkCodecV1::Lz4Frame,
            &compressed,
            locator.chunk_uncompressed_size(),
            MAX_CHUNK_UNCOMPRESSED_BYTES_V1,
        )
        .unwrap();
        (locator, decoded)
    }

    fn manifest_for_chunk(
        pack: &EncodedPackV1,
        decoded: &[u8],
        page_offset: u32,
    ) -> (ManifestV1, Vec<u8>) {
        let compressed = compress(ChunkCodecV1::Lz4Frame, decoded).unwrap();
        let locator = PageLocatorV1::new(
            pack.sha256(),
            CommitSeq::new(1),
            ByteRangeV1::new(0, compressed.len() as u64).unwrap(),
            Sha256Hash::digest(&compressed),
            decoded.len() as u32,
            page_offset,
        )
        .unwrap();
        (sample_manifest(pack, locator), compressed)
    }

    #[test]
    fn direct_page_one_decode_verifies_and_returns_the_record() {
        let pack = sample_pack();
        let (locator, compressed) = page_one_chunk(&pack);
        let manifest = sample_manifest(&pack, locator);

        let page = decode_page_one_v1(&manifest, &compressed).unwrap();

        assert_eq!(page.commit_seq(), CommitSeq::new(1));
        assert_eq!(page.frame_number(), 1);
        assert_eq!(page.page_number(), 1);
        assert_eq!(page.database_size_pages(), 2);
        assert_eq!(page.bytes(), &[1; 512]);
    }

    #[test]
    fn direct_page_one_decode_rejects_length_and_hash_mismatches() {
        let pack = sample_pack();
        let (locator, compressed) = page_one_chunk(&pack);
        let manifest = sample_manifest(&pack, locator);

        assert!(matches!(
            decode_page_one_v1(&manifest, &compressed[..compressed.len() - 1]),
            Err(FormatError::TruncatedPack {
                section: "chunk",
                ..
            })
        ));

        let mut corrupted = compressed;
        corrupted[0] ^= 0xff;
        assert!(matches!(
            decode_page_one_v1(&manifest, &corrupted),
            Err(FormatError::HashMismatch {
                object: "pack chunk"
            })
        ));
    }

    #[test]
    fn direct_page_one_decode_checks_commit_and_page_metadata() {
        let pack = sample_pack();
        let (locator, mut decoded) = decoded_page_one_chunk(&pack);
        let record_offset = locator.page_offset() as usize - PACK_RECORD_HEADER_SIZE_V1;

        decoded[record_offset..record_offset + 8].copy_from_slice(&2u64.to_be_bytes());
        let (manifest, compressed) = manifest_for_chunk(&pack, &decoded, locator.page_offset());
        assert!(matches!(
            decode_page_one_v1(&manifest, &compressed),
            Err(FormatError::LineageMismatch {
                field: "page-one commit sequence"
            })
        ));

        decoded[record_offset..record_offset + 8].copy_from_slice(&1u64.to_be_bytes());
        decoded[record_offset + 16..record_offset + 20].copy_from_slice(&2u32.to_be_bytes());
        let (manifest, compressed) = manifest_for_chunk(&pack, &decoded, locator.page_offset());
        assert!(matches!(
            decode_page_one_v1(&manifest, &compressed),
            Err(FormatError::InvalidPackBytes {
                section: "record",
                reason: "page-one locator does not reference page one"
            })
        ));
    }

    #[test]
    fn direct_page_one_decode_checks_record_header_and_bounds() {
        let pack = sample_pack();
        let (locator, mut decoded) = decoded_page_one_chunk(&pack);
        let record_offset = locator.page_offset() as usize - PACK_RECORD_HEADER_SIZE_V1;
        decoded[record_offset + 24] = 1;
        let (manifest, compressed) = manifest_for_chunk(&pack, &decoded, locator.page_offset());
        assert!(matches!(
            decode_page_one_v1(&manifest, &compressed),
            Err(FormatError::InvalidPackBytes {
                section: "record",
                reason: "reserved bytes are nonzero"
            })
        ));

        let (original_locator, compressed) = page_one_chunk(&pack);
        let invalid_locator = PageLocatorV1::new(
            original_locator.pack_sha256(),
            original_locator.commit_seq(),
            original_locator.chunk_range(),
            original_locator.chunk_sha256(),
            original_locator.chunk_uncompressed_size(),
            0,
        )
        .unwrap();
        let manifest = sample_manifest(&pack, invalid_locator);
        assert!(matches!(
            decode_page_one_v1(&manifest, &compressed),
            Err(FormatError::InvalidPackBytes {
                section: "record",
                reason: "page-one offset precedes its record header"
            })
        ));
    }

    #[test]
    fn pack_semantically_invalid_authenticated_index_is_rejected() {
        let encoded = sample_pack();
        let mut bytes = encoded.bytes().to_vec();
        let page_index = encoded.footer().page_index_range().offset() as usize;
        let first_record_index = page_index + 16 + 32;
        let second_record_index = page_index + 16 + 40 + 32;
        let duplicate = bytes[first_record_index..first_record_index + 8].to_vec();
        bytes[second_record_index..second_record_index + 8].copy_from_slice(&duplicate);

        let index_range = encoded.footer().index_range();
        let index_hash = Sha256Hash::digest(checked_slice(&bytes, index_range, "index").unwrap());
        let trailer = bytes.len() - PACK_TRAILER_SIZE_V1;
        bytes[trailer + 144..trailer + 176].copy_from_slice(index_hash.as_bytes());
        let root = calculate_root(
            &bytes[trailer..trailer + 176],
            &bytes[trailer + 208..trailer + 256],
        );
        bytes[trailer + 176..trailer + 208].copy_from_slice(root.as_bytes());

        assert!(matches!(
            decode_pack_v1(&bytes),
            Err(FormatError::InvalidPackBytes {
                section: "index",
                reason: "duplicate record ordinal"
            })
        ));
    }
}
