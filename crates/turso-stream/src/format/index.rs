//! Strict page-version, commit, and chunk directory parsing.

use std::cmp::Ordering;

use super::{
    ByteRangeV1, ChunkCodecV1, CommitSeq, FormatError, PackFooterV1, PackHistoryV1, Result,
    Sha256Hash, MAX_CHUNK_COMPRESSED_BYTES_V1, MAX_PACK_BYTES_V1, MAX_PACK_UNCOMPRESSED_BYTES_V1,
    PACK_HEADER_SIZE_V1, PACK_RECORD_HEADER_SIZE_V1,
};

const SECTION_HEADER_SIZE: usize = 16;
const PAGE_ENTRY_SIZE: usize = 40;
const COMMIT_ENTRY_SIZE: usize = 40;
const CHUNK_ENTRY_SIZE: usize = 96;

const PAGE_INDEX_MAGIC: &[u8; 8] = b"TSPPAGE1";
const COMMIT_DIRECTORY_MAGIC: &[u8; 8] = b"TSPCMIT1";
const CHUNK_DIRECTORY_MAGIC: &[u8; 8] = b"TSPCHNK1";

/// One stored version in the page-oriented lookup index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageVersionEntryV1 {
    page_number: u32,
    chunk_id: u32,
    commit_seq: CommitSeq,
    frame_number: u64,
    record_offset: u32,
    record_index: u64,
}

impl PageVersionEntryV1 {
    pub(crate) const fn new(
        page_number: u32,
        chunk_id: u32,
        commit_seq: CommitSeq,
        frame_number: u64,
        record_offset: u32,
        record_index: u64,
    ) -> Self {
        Self {
            page_number,
            chunk_id,
            commit_seq,
            frame_number,
            record_offset,
            record_index,
        }
    }

    /// Returns the 1-based SQLite page number.
    pub const fn page_number(self) -> u32 {
        self.page_number
    }

    /// Returns the containing chunk identifier.
    pub const fn chunk_id(self) -> u32 {
        self.chunk_id
    }

    /// Returns the commit containing this version.
    pub const fn commit_seq(self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the WAL frame number or snapshot ordinal.
    pub const fn frame_number(self) -> u64 {
        self.frame_number
    }

    /// Returns the record offset in the decoded chunk.
    pub const fn record_offset(self) -> u32 {
        self.record_offset
    }

    /// Returns the page-byte offset in the decoded chunk.
    pub const fn page_offset(self) -> u32 {
        self.record_offset + PACK_RECORD_HEADER_SIZE_V1 as u32
    }

    /// Returns the pack-wide stored-record ordinal.
    pub const fn record_index(self) -> u64 {
        self.record_index
    }

    fn key(self) -> (u32, CommitSeq, u64) {
        (self.page_number, self.commit_seq, self.frame_number)
    }
}

/// One transaction in the pack commit directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitDirectoryEntryV1 {
    commit_seq: CommitSeq,
    first_frame_number: u64,
    last_frame_number: u64,
    first_record_index: u64,
    record_count: u32,
    database_size_pages: u32,
}

impl CommitDirectoryEntryV1 {
    pub(crate) const fn new(
        commit_seq: CommitSeq,
        first_frame_number: u64,
        last_frame_number: u64,
        first_record_index: u64,
        record_count: u32,
        database_size_pages: u32,
    ) -> Self {
        Self {
            commit_seq,
            first_frame_number,
            last_frame_number,
            first_record_index,
            record_count,
            database_size_pages,
        }
    }

    /// Returns the remote commit sequence.
    pub const fn commit_seq(self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the first source frame or snapshot ordinal.
    pub const fn first_frame_number(self) -> u64 {
        self.first_frame_number
    }

    /// Returns the final frame or snapshot ordinal.
    pub const fn last_frame_number(self) -> u64 {
        self.last_frame_number
    }

    /// Returns the first stored-record ordinal.
    pub const fn first_record_index(self) -> u64 {
        self.first_record_index
    }

    /// Returns the number of stored records for this commit.
    pub const fn record_count(self) -> u32 {
        self.record_count
    }

    /// Returns the database size after this commit.
    pub const fn database_size_pages(self) -> u32 {
        self.database_size_pages
    }
}

/// A compressed chunk and the digest required to verify it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkDescriptorV1 {
    id: u32,
    codec: ChunkCodecV1,
    compressed_range: ByteRangeV1,
    uncompressed_size: u32,
    record_count: u32,
    first_record_index: u64,
    first_commit_seq: CommitSeq,
    last_commit_seq: CommitSeq,
    sha256: Sha256Hash,
}

impl ChunkDescriptorV1 {
    #[allow(clippy::too_many_arguments)]
    pub(crate) const fn new(
        id: u32,
        codec: ChunkCodecV1,
        compressed_range: ByteRangeV1,
        uncompressed_size: u32,
        record_count: u32,
        first_record_index: u64,
        first_commit_seq: CommitSeq,
        last_commit_seq: CommitSeq,
        sha256: Sha256Hash,
    ) -> Self {
        Self {
            id,
            codec,
            compressed_range,
            uncompressed_size,
            record_count,
            first_record_index,
            first_commit_seq,
            last_commit_seq,
            sha256,
        }
    }

    /// Returns the zero-based chunk identifier.
    pub const fn id(self) -> u32 {
        self.id
    }

    /// Returns the chunk compression algorithm.
    pub const fn codec(self) -> ChunkCodecV1 {
        self.codec
    }

    /// Returns the exact compressed byte range.
    pub const fn compressed_range(self) -> ByteRangeV1 {
        self.compressed_range
    }

    /// Returns the verified decoded size.
    pub const fn uncompressed_size(self) -> u32 {
        self.uncompressed_size
    }

    /// Returns the number of complete records in the chunk.
    pub const fn record_count(self) -> u32 {
        self.record_count
    }

    /// Returns the first pack-wide stored-record ordinal.
    pub const fn first_record_index(self) -> u64 {
        self.first_record_index
    }

    /// Returns the first commit represented by this chunk.
    pub const fn first_commit_seq(self) -> CommitSeq {
        self.first_commit_seq
    }

    /// Returns the last commit represented by this chunk.
    pub const fn last_commit_seq(self) -> CommitSeq {
        self.last_commit_seq
    }

    /// Returns the digest of the compressed bytes.
    pub const fn sha256(self) -> Sha256Hash {
        self.sha256
    }
}

/// Verified page, commit, and chunk directories for one pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackIndexV1 {
    page_versions: Vec<PageVersionEntryV1>,
    commits: Vec<CommitDirectoryEntryV1>,
    chunks: Vec<ChunkDescriptorV1>,
    record_order: Vec<usize>,
}

impl PackIndexV1 {
    /// Decodes an index bound only to a parsed footer, without a manifest reference.
    pub fn decode_unverified(footer: &PackFooterV1, bytes: &[u8]) -> Result<Self> {
        let expected = usize_from_u64(footer.index_range().length(), "index length")?;
        if bytes.len() != expected {
            return Err(FormatError::TruncatedPack {
                section: "index",
                expected,
                actual: bytes.len(),
            });
        }
        if Sha256Hash::digest(bytes) != footer.index_sha256() {
            return Err(FormatError::HashMismatch {
                object: "pack index",
            });
        }

        let combined = footer.index_range();
        let page_bytes = section_bytes(combined, footer.page_index_range(), bytes)?;
        let commit_bytes = section_bytes(combined, footer.commit_directory_range(), bytes)?;
        let chunk_bytes = section_bytes(combined, footer.chunk_directory_range(), bytes)?;

        let page_versions = decode_page_versions(page_bytes, footer.page_version_count())?;
        let commits = decode_commits(commit_bytes, footer.commit_count())?;
        let chunks = decode_chunks(chunk_bytes, footer.chunk_count())?;
        let mut index = Self {
            page_versions,
            commits,
            chunks,
            record_order: Vec::new(),
        };
        index.record_order = index.validate(footer)?;
        Ok(index)
    }

    pub(crate) fn from_parts(
        page_versions: Vec<PageVersionEntryV1>,
        commits: Vec<CommitDirectoryEntryV1>,
        chunks: Vec<ChunkDescriptorV1>,
    ) -> Self {
        Self {
            page_versions,
            commits,
            chunks,
            record_order: Vec::new(),
        }
    }

    /// Returns page versions sorted by page, commit, then frame.
    pub fn page_versions(&self) -> &[PageVersionEntryV1] {
        &self.page_versions
    }

    /// Returns commits in increasing sequence order.
    pub fn commits(&self) -> &[CommitDirectoryEntryV1] {
        &self.commits
    }

    /// Returns chunks in object order.
    pub fn chunks(&self) -> &[ChunkDescriptorV1] {
        &self.chunks
    }

    /// Finds the newest stored page version visible at a commit.
    pub fn find_page(&self, page_number: u32, at_commit: CommitSeq) -> Option<&PageVersionEntryV1> {
        let end = self.page_versions.partition_point(|entry| {
            entry.page_number < page_number
                || (entry.page_number == page_number && entry.commit_seq <= at_commit)
        });
        self.page_versions[..end]
            .last()
            .filter(|entry| entry.page_number == page_number)
    }

    /// Returns every stored version of a page.
    pub fn page_versions_for(&self, page_number: u32) -> &[PageVersionEntryV1] {
        let start = self
            .page_versions
            .partition_point(|entry| entry.page_number < page_number);
        let end = self
            .page_versions
            .partition_point(|entry| entry.page_number <= page_number);
        &self.page_versions[start..end]
    }

    /// Returns a chunk by identifier.
    pub fn chunk(&self, chunk_id: u32) -> Option<&ChunkDescriptorV1> {
        self.chunks
            .get(chunk_id as usize)
            .filter(|chunk| chunk.id == chunk_id)
    }

    fn validate(&self, footer: &PackFooterV1) -> Result<Vec<usize>> {
        if self.page_versions.len() as u64 != footer.page_version_count()
            || self.commits.len() as u32 != footer.commit_count()
            || self.chunks.len() as u32 != footer.chunk_count()
        {
            return invalid_index("directory counts do not match the trailer");
        }

        for pair in self.page_versions.windows(2) {
            if pair[0].key().cmp(&pair[1].key()) != Ordering::Less {
                return invalid_index("page versions are not strictly ordered");
            }
        }
        for pair in self.commits.windows(2) {
            if pair[0].commit_seq >= pair[1].commit_seq {
                return invalid_index("commit sequences are not strictly ordered");
            }
        }
        if self.commits.first().map(|entry| entry.commit_seq) != Some(footer.min_commit_seq())
            || self.commits.last().map(|entry| entry.commit_seq) != Some(footer.max_commit_seq())
        {
            return invalid_index("commit range does not match the trailer");
        }

        let record_count = usize_from_u64(footer.page_version_count(), "record count")?;
        let record_size = PACK_RECORD_HEADER_SIZE_V1
            .checked_add(footer.page_size() as usize)
            .ok_or(FormatError::InvalidPackBytes {
                section: "index",
                reason: "record size overflow",
            })?;
        let aggregate_decoded_size = footer
            .page_version_count()
            .checked_mul(record_size as u64)
            .ok_or(FormatError::PackLimitExceeded {
                resource: "decoded pack",
                actual: u64::MAX,
                maximum: MAX_PACK_UNCOMPRESSED_BYTES_V1,
            })?;
        if aggregate_decoded_size > MAX_PACK_UNCOMPRESSED_BYTES_V1 {
            return Err(FormatError::PackLimitExceeded {
                resource: "decoded pack",
                actual: aggregate_decoded_size,
                maximum: MAX_PACK_UNCOMPRESSED_BYTES_V1,
            });
        }
        let mut by_record = vec![None; record_count];
        for (entry_index, entry) in self.page_versions.iter().enumerate() {
            if entry.page_number == 0 {
                return invalid_index("page zero is not valid");
            }
            let ordinal = usize_from_u64(entry.record_index, "record ordinal")?;
            let slot = by_record
                .get_mut(ordinal)
                .ok_or(FormatError::InvalidPackBytes {
                    section: "index",
                    reason: "record ordinal is out of range",
                })?;
            if slot.replace(entry_index).is_some() {
                return invalid_index("duplicate record ordinal");
            }
        }
        if by_record.iter().any(Option::is_none) {
            return invalid_index("record ordinals are not contiguous");
        }

        let mut next_range_offset = PACK_HEADER_SIZE_V1 as u64;
        let mut next_record = 0u64;
        let mut summed_decoded_size = 0u64;
        for (expected_id, chunk) in self.chunks.iter().enumerate() {
            if chunk.id as usize != expected_id
                || chunk.record_count == 0
                || chunk.first_record_index != next_record
                || chunk.first_commit_seq > chunk.last_commit_seq
            {
                return invalid_index("invalid chunk ordering or span");
            }
            if chunk.compressed_range.offset() != next_range_offset
                || chunk.compressed_range.end() > footer.page_index_range().offset()
            {
                return invalid_index("compressed chunk ranges are not contiguous");
            }
            if chunk.compressed_range.length() > MAX_CHUNK_COMPRESSED_BYTES_V1 {
                return Err(FormatError::PackLimitExceeded {
                    resource: "compressed chunk",
                    actual: chunk.compressed_range.length(),
                    maximum: MAX_CHUNK_COMPRESSED_BYTES_V1,
                });
            }
            next_range_offset = chunk.compressed_range.end();

            let expected_size = u64::from(chunk.record_count)
                .checked_mul(record_size as u64)
                .ok_or(FormatError::InvalidPackBytes {
                    section: "index",
                    reason: "decoded chunk size overflow",
                })?;
            if expected_size != u64::from(chunk.uncompressed_size)
                || expected_size > u64::from(super::pack::MAX_CHUNK_UNCOMPRESSED_BYTES_V1)
            {
                return invalid_index("invalid decoded chunk size");
            }
            summed_decoded_size = summed_decoded_size
                .checked_add(u64::from(chunk.uncompressed_size))
                .ok_or(FormatError::PackLimitExceeded {
                    resource: "decoded pack",
                    actual: u64::MAX,
                    maximum: MAX_PACK_UNCOMPRESSED_BYTES_V1,
                })?;

            let end_record = next_record
                .checked_add(u64::from(chunk.record_count))
                .ok_or(FormatError::InvalidPackBytes {
                    section: "index",
                    reason: "chunk record span overflow",
                })?;
            if end_record > footer.page_version_count() {
                return invalid_index("chunk record span is out of range");
            }
            for ordinal in next_record..end_record {
                let entry = &self.page_versions[by_record[ordinal as usize].unwrap()];
                let local = ordinal - next_record;
                let expected_offset =
                    local
                        .checked_mul(record_size as u64)
                        .ok_or(FormatError::InvalidPackBytes {
                            section: "index",
                            reason: "record offset overflow",
                        })?;
                if entry.chunk_id != chunk.id
                    || u64::from(entry.record_offset) != expected_offset
                    || entry.commit_seq < chunk.first_commit_seq
                    || entry.commit_seq > chunk.last_commit_seq
                {
                    return invalid_index("page locator does not match its chunk");
                }
            }
            let first = &self.page_versions[by_record[next_record as usize].unwrap()];
            let last = &self.page_versions[by_record[(end_record - 1) as usize].unwrap()];
            if first.commit_seq != chunk.first_commit_seq
                || last.commit_seq != chunk.last_commit_seq
            {
                return invalid_index("chunk commit range is inconsistent");
            }
            next_record = end_record;
        }
        if next_range_offset != footer.page_index_range().offset()
            || next_record != footer.page_version_count()
        {
            return invalid_index("chunk directory does not cover the pack payload");
        }
        if summed_decoded_size != aggregate_decoded_size {
            return invalid_index("chunk decoded sizes do not cover the pack records");
        }

        let mut next_commit_record = 0u64;
        for commit in &self.commits {
            if commit.database_size_pages == 0
                || commit.first_frame_number > commit.last_frame_number
                || commit.first_record_index != next_commit_record
                || (footer.history() == PackHistoryV1::Preserve && commit.record_count == 0)
            {
                return invalid_index("invalid commit directory entry");
            }
            let end = next_commit_record
                .checked_add(u64::from(commit.record_count))
                .ok_or(FormatError::InvalidPackBytes {
                    section: "index",
                    reason: "commit record span overflow",
                })?;
            if end > footer.page_version_count() {
                return invalid_index("commit record span is out of range");
            }
            for ordinal in next_commit_record..end {
                let entry = &self.page_versions[by_record[ordinal as usize].unwrap()];
                if entry.commit_seq != commit.commit_seq
                    || entry.frame_number < commit.first_frame_number
                    || entry.frame_number > commit.last_frame_number
                    || entry.page_number > commit.database_size_pages
                {
                    return invalid_index("commit span does not match page records");
                }
            }
            next_commit_record = end;
        }
        if next_commit_record != footer.page_version_count() {
            return invalid_index("commit directory does not cover stored records");
        }
        if footer.kind() == super::PackKindV1::Base {
            let database_size_pages = self.commits[0].database_size_pages;
            if self.page_versions.len() as u64 != u64::from(database_size_pages)
                || self
                    .page_versions
                    .iter()
                    .zip(1..=database_size_pages)
                    .any(|(entry, expected)| entry.page_number != expected)
            {
                return invalid_index("base pack must index every database page exactly once");
            }
        }
        Ok(by_record.into_iter().flatten().collect())
    }

    pub(crate) fn entry_by_record_index(&self, record_index: u64) -> Option<&PageVersionEntryV1> {
        let ordinal = usize::try_from(record_index).ok()?;
        let position = *self.record_order.get(ordinal)?;
        self.page_versions.get(position)
    }
}

pub(crate) struct EncodedIndexSections {
    pub page_versions: Vec<u8>,
    pub commits: Vec<u8>,
    pub chunks: Vec<u8>,
}

pub(crate) fn encode_sections(index: &PackIndexV1) -> Result<EncodedIndexSections> {
    Ok(EncodedIndexSections {
        page_versions: encode_page_versions(&index.page_versions)?,
        commits: encode_commits(&index.commits)?,
        chunks: encode_chunks(&index.chunks)?,
    })
}

fn encode_page_versions(entries: &[PageVersionEntryV1]) -> Result<Vec<u8>> {
    let mut bytes = section_header(PAGE_INDEX_MAGIC, PAGE_ENTRY_SIZE, entries.len())?;
    for entry in entries {
        bytes.extend_from_slice(&entry.page_number.to_be_bytes());
        bytes.extend_from_slice(&entry.chunk_id.to_be_bytes());
        bytes.extend_from_slice(&entry.commit_seq.get().to_be_bytes());
        bytes.extend_from_slice(&entry.frame_number.to_be_bytes());
        bytes.extend_from_slice(&entry.record_offset.to_be_bytes());
        bytes.extend_from_slice(&0u32.to_be_bytes());
        bytes.extend_from_slice(&entry.record_index.to_be_bytes());
    }
    Ok(bytes)
}

fn encode_commits(entries: &[CommitDirectoryEntryV1]) -> Result<Vec<u8>> {
    let mut bytes = section_header(COMMIT_DIRECTORY_MAGIC, COMMIT_ENTRY_SIZE, entries.len())?;
    for entry in entries {
        bytes.extend_from_slice(&entry.commit_seq.get().to_be_bytes());
        bytes.extend_from_slice(&entry.first_frame_number.to_be_bytes());
        bytes.extend_from_slice(&entry.last_frame_number.to_be_bytes());
        bytes.extend_from_slice(&entry.first_record_index.to_be_bytes());
        bytes.extend_from_slice(&entry.record_count.to_be_bytes());
        bytes.extend_from_slice(&entry.database_size_pages.to_be_bytes());
    }
    Ok(bytes)
}

fn encode_chunks(entries: &[ChunkDescriptorV1]) -> Result<Vec<u8>> {
    let mut bytes = section_header(CHUNK_DIRECTORY_MAGIC, CHUNK_ENTRY_SIZE, entries.len())?;
    for entry in entries {
        bytes.extend_from_slice(&entry.id.to_be_bytes());
        bytes.push(entry.codec.id());
        bytes.extend_from_slice(&[0; 3]);
        bytes.extend_from_slice(&entry.compressed_range.offset().to_be_bytes());
        bytes.extend_from_slice(&entry.compressed_range.length().to_be_bytes());
        bytes.extend_from_slice(&entry.uncompressed_size.to_be_bytes());
        bytes.extend_from_slice(&entry.record_count.to_be_bytes());
        bytes.extend_from_slice(&entry.first_record_index.to_be_bytes());
        bytes.extend_from_slice(&entry.first_commit_seq.get().to_be_bytes());
        bytes.extend_from_slice(&entry.last_commit_seq.get().to_be_bytes());
        bytes.extend_from_slice(entry.sha256.as_bytes());
        bytes.extend_from_slice(&[0; 8]);
    }
    Ok(bytes)
}

fn decode_page_versions(bytes: &[u8], expected_count: u64) -> Result<Vec<PageVersionEntryV1>> {
    let count = validate_section(
        bytes,
        PAGE_INDEX_MAGIC,
        PAGE_ENTRY_SIZE,
        expected_count,
        "page index",
    )?;
    let mut entries = Vec::with_capacity(count);
    for entry in bytes[SECTION_HEADER_SIZE..].chunks_exact(PAGE_ENTRY_SIZE) {
        require_zero(&entry[28..32], "page index", "reserved bytes are nonzero")?;
        entries.push(PageVersionEntryV1::new(
            read_u32(entry, 0),
            read_u32(entry, 4),
            CommitSeq::new(read_u64(entry, 8)),
            read_u64(entry, 16),
            read_u32(entry, 24),
            read_u64(entry, 32),
        ));
    }
    Ok(entries)
}

fn decode_commits(bytes: &[u8], expected_count: u32) -> Result<Vec<CommitDirectoryEntryV1>> {
    let count = validate_section(
        bytes,
        COMMIT_DIRECTORY_MAGIC,
        COMMIT_ENTRY_SIZE,
        u64::from(expected_count),
        "commit directory",
    )?;
    let mut entries = Vec::with_capacity(count);
    for entry in bytes[SECTION_HEADER_SIZE..].chunks_exact(COMMIT_ENTRY_SIZE) {
        entries.push(CommitDirectoryEntryV1::new(
            CommitSeq::new(read_u64(entry, 0)),
            read_u64(entry, 8),
            read_u64(entry, 16),
            read_u64(entry, 24),
            read_u32(entry, 32),
            read_u32(entry, 36),
        ));
    }
    Ok(entries)
}

fn decode_chunks(bytes: &[u8], expected_count: u32) -> Result<Vec<ChunkDescriptorV1>> {
    let count = validate_section(
        bytes,
        CHUNK_DIRECTORY_MAGIC,
        CHUNK_ENTRY_SIZE,
        u64::from(expected_count),
        "chunk directory",
    )?;
    let mut entries = Vec::with_capacity(count);
    for entry in bytes[SECTION_HEADER_SIZE..].chunks_exact(CHUNK_ENTRY_SIZE) {
        require_zero(
            &entry[5..8],
            "chunk directory",
            "reserved bytes are nonzero",
        )?;
        require_zero(
            &entry[88..96],
            "chunk directory",
            "reserved bytes are nonzero",
        )?;
        entries.push(ChunkDescriptorV1::new(
            read_u32(entry, 0),
            ChunkCodecV1::from_id(entry[4])?,
            ByteRangeV1::new(read_u64(entry, 8), read_u64(entry, 16)).map_err(|_| {
                FormatError::InvalidPackBytes {
                    section: "chunk directory",
                    reason: "invalid compressed range",
                }
            })?,
            read_u32(entry, 24),
            read_u32(entry, 28),
            read_u64(entry, 32),
            CommitSeq::new(read_u64(entry, 40)),
            CommitSeq::new(read_u64(entry, 48)),
            read_hash(entry, 56),
        ));
    }
    Ok(entries)
}

fn section_header(magic: &[u8; 8], entry_size: usize, count: usize) -> Result<Vec<u8>> {
    let count = u32::try_from(count).map_err(|_| FormatError::PackLimitExceeded {
        resource: "directory entries",
        actual: count as u64,
        maximum: u64::from(u32::MAX),
    })?;
    let capacity = SECTION_HEADER_SIZE
        .checked_add(entry_size.checked_mul(count as usize).ok_or(
            FormatError::InvalidPackBytes {
                section: "index",
                reason: "directory size overflow",
            },
        )?)
        .ok_or(FormatError::InvalidPackBytes {
            section: "index",
            reason: "directory size overflow",
        })?;
    let mut bytes = Vec::with_capacity(capacity);
    bytes.extend_from_slice(magic);
    bytes.extend_from_slice(&(entry_size as u16).to_be_bytes());
    bytes.extend_from_slice(&0u16.to_be_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    Ok(bytes)
}

fn validate_section(
    bytes: &[u8],
    magic: &[u8; 8],
    entry_size: usize,
    expected_count: u64,
    section: &'static str,
) -> Result<usize> {
    if bytes.len() < SECTION_HEADER_SIZE {
        return Err(FormatError::TruncatedPack {
            section,
            expected: SECTION_HEADER_SIZE,
            actual: bytes.len(),
        });
    }
    if &bytes[..8] != magic || read_u16(bytes, 8) as usize != entry_size || read_u16(bytes, 10) != 0
    {
        return Err(FormatError::InvalidPackBytes {
            section,
            reason: "invalid section header",
        });
    }
    let count = u64::from(read_u32(bytes, 12));
    if count != expected_count {
        return Err(FormatError::InvalidPackBytes {
            section,
            reason: "entry count does not match the trailer",
        });
    }
    let expected_len =
        (SECTION_HEADER_SIZE as u64)
            .checked_add(count.checked_mul(entry_size as u64).ok_or(
                FormatError::InvalidPackBytes {
                    section,
                    reason: "section size overflow",
                },
            )?)
            .ok_or(FormatError::InvalidPackBytes {
                section,
                reason: "section size overflow",
            })?;
    if expected_len > MAX_PACK_BYTES_V1 || bytes.len() as u64 != expected_len {
        return Err(FormatError::InvalidPackBytes {
            section,
            reason: "section length does not match its entry count",
        });
    }
    usize_from_u64(count, "directory entry count")
}

fn section_bytes(combined: ByteRangeV1, section: ByteRangeV1, bytes: &[u8]) -> Result<&[u8]> {
    let start =
        section
            .offset()
            .checked_sub(combined.offset())
            .ok_or(FormatError::InvalidPackBytes {
                section: "index",
                reason: "section starts before the combined index",
            })?;
    let end =
        section
            .end()
            .checked_sub(combined.offset())
            .ok_or(FormatError::InvalidPackBytes {
                section: "index",
                reason: "section ends before the combined index",
            })?;
    let start = usize_from_u64(start, "section offset")?;
    let end = usize_from_u64(end, "section end")?;
    bytes.get(start..end).ok_or(FormatError::InvalidPackBytes {
        section: "index",
        reason: "section falls outside the combined index",
    })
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

fn require_zero(bytes: &[u8], section: &'static str, reason: &'static str) -> Result<()> {
    if bytes.iter().any(|byte| *byte != 0) {
        return Err(FormatError::InvalidPackBytes { section, reason });
    }
    Ok(())
}

fn usize_from_u64(value: u64, resource: &'static str) -> Result<usize> {
    usize::try_from(value).map_err(|_| FormatError::PackLimitExceeded {
        resource,
        actual: value,
        maximum: usize::MAX as u64,
    })
}

fn invalid_index<T>(reason: &'static str) -> Result<T> {
    Err(FormatError::InvalidPackBytes {
        section: "index",
        reason,
    })
}
