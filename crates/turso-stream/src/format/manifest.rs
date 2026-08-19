use serde::{Deserialize, Serialize};

use super::{
    decode_canonical, encode_canonical, validate_page_size, CommitSeq, DatabaseId, EncodedMetadata,
    FormatError, Generation, ObjectKey, Result, Revision, Sha256Hash, FORMAT_VERSION_V1,
    MAX_CHUNK_COMPRESSED_BYTES_V1, MAX_CHUNK_UNCOMPRESSED_BYTES_V1, MAX_DELTA_PACKS_V1,
    MAX_INDEX_BYTES_V1, MAX_MANIFEST_BYTES_V1, MAX_PACK_BYTES_V1, PACK_HEADER_SIZE_V1,
    PACK_TRAILER_SIZE_V1,
};

/// A nonempty half-open byte range represented by offset and length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ByteRangeV1 {
    offset: u64,
    length: u64,
}

impl ByteRangeV1 {
    /// Creates a range, rejecting empty ranges and end-offset overflow.
    pub fn new(offset: u64, length: u64) -> Result<Self> {
        Self::new_named(offset, length, "byte")
    }

    fn new_named(offset: u64, length: u64, field: &'static str) -> Result<Self> {
        if length == 0 || offset.checked_add(length).is_none() {
            return Err(FormatError::InvalidRange { field });
        }
        Ok(Self { offset, length })
    }

    fn validate_within(self, size: u64, field: &'static str) -> Result<()> {
        if self.end() > size {
            return Err(FormatError::InvalidRange { field });
        }
        Ok(())
    }

    /// Returns the inclusive start offset.
    pub const fn offset(self) -> u64 {
        self.offset
    }

    /// Returns the range length.
    pub const fn length(self) -> u64 {
        self.length
    }

    /// Returns the exclusive end offset.
    pub const fn end(self) -> u64 {
        // Construction proves this addition cannot overflow.
        self.offset + self.length
    }
}

/// The role of a pack in a manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PackKindV1 {
    /// A complete database snapshot at one commit.
    Base,
    /// One or more commits applied after the preceding pack.
    Delta,
}

/// Inputs used to construct a validated pack reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackRefV1Params {
    /// Database lineage embedded in the pack.
    pub database_id: DatabaseId,
    /// Generation embedded in the pack.
    pub generation: Generation,
    /// Pack role.
    pub kind: PackKindV1,
    /// First commit represented by the pack.
    pub min_commit_seq: CommitSeq,
    /// Last commit represented by the pack.
    pub max_commit_seq: CommitSeq,
    /// Content-addressed object key.
    pub object_key: ObjectKey,
    /// Hash of the complete pack bytes.
    pub sha256: Sha256Hash,
    /// Root covering the header, directories, and per-chunk digests.
    pub root_sha256: Sha256Hash,
    /// Complete object size.
    pub size_bytes: u64,
    /// Combined page, commit, and chunk directory range.
    pub index_range: ByteRangeV1,
    /// Smallest page number represented by the pack.
    pub min_page_number: u32,
    /// Largest page number represented by the pack.
    pub max_page_number: u32,
    /// Number of page versions represented by the pack.
    pub page_version_count: u64,
}

/// An immutable content-addressed pack referenced by a manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PackRefV1 {
    database_id: DatabaseId,
    generation: Generation,
    kind: PackKindV1,
    min_commit_seq: CommitSeq,
    max_commit_seq: CommitSeq,
    object_key: ObjectKey,
    sha256: Sha256Hash,
    root_sha256: Sha256Hash,
    size_bytes: u64,
    index_range: ByteRangeV1,
    min_page_number: u32,
    max_page_number: u32,
    page_version_count: u64,
}

impl PackRefV1 {
    /// Creates and validates a pack reference.
    pub fn new(params: PackRefV1Params) -> Result<Self> {
        let pack = Self {
            database_id: params.database_id,
            generation: params.generation,
            kind: params.kind,
            min_commit_seq: params.min_commit_seq,
            max_commit_seq: params.max_commit_seq,
            object_key: params.object_key,
            sha256: params.sha256,
            root_sha256: params.root_sha256,
            size_bytes: params.size_bytes,
            index_range: params.index_range,
            min_page_number: params.min_page_number,
            max_page_number: params.max_page_number,
            page_version_count: params.page_version_count,
        };
        pack.validate()?;
        Ok(pack)
    }

    /// Revalidates this reference's self-contained invariants.
    pub fn validate(&self) -> Result<()> {
        if self.min_commit_seq > self.max_commit_seq {
            return Err(FormatError::InvalidPack {
                reason: "minimum commit sequence exceeds maximum",
            });
        }
        if self.kind == PackKindV1::Base && self.min_commit_seq != self.max_commit_seq {
            return Err(FormatError::InvalidPack {
                reason: "a base pack must represent exactly one snapshot commit",
            });
        }
        if self.size_bytes == 0 {
            return Err(FormatError::InvalidPack {
                reason: "pack size must be nonzero",
            });
        }
        if self.size_bytes > MAX_PACK_BYTES_V1 {
            return Err(FormatError::PackLimitExceeded {
                resource: "object",
                actual: self.size_bytes,
                maximum: MAX_PACK_BYTES_V1,
            });
        }
        self.index_range
            .validate_within(self.size_bytes, "pack index")?;
        if self.index_range.length() > MAX_INDEX_BYTES_V1 {
            return Err(FormatError::PackLimitExceeded {
                resource: "index",
                actual: self.index_range.length(),
                maximum: MAX_INDEX_BYTES_V1,
            });
        }
        let trailer_offset = self
            .size_bytes
            .checked_sub(PACK_TRAILER_SIZE_V1 as u64)
            .ok_or(FormatError::InvalidRange {
                field: "pack index",
            })?;
        if self.index_range.offset() <= PACK_HEADER_SIZE_V1 as u64
            || self.index_range.end() != trailer_offset
        {
            return Err(FormatError::InvalidRange {
                field: "pack index",
            });
        }
        if self.min_page_number == 0
            || self.max_page_number < self.min_page_number
            || self.page_version_count == 0
            || (self.min_page_number != self.max_page_number && self.page_version_count < 2)
            || self.page_version_count > self.size_bytes
        {
            return Err(FormatError::InvalidPack {
                reason: "invalid page summary",
            });
        }
        if self.kind == PackKindV1::Base
            && (self.min_page_number != 1
                || self.page_version_count != u64::from(self.max_page_number))
        {
            return Err(FormatError::InvalidPack {
                reason: "a base snapshot must contain one version of every page",
            });
        }

        let expected_key = ObjectKey::pack(&self.database_id, self.sha256);
        if self.object_key != expected_key {
            return Err(FormatError::ObjectKeyMismatch { object: "pack" });
        }
        Ok(())
    }

    fn contains_commit(&self, commit_seq: CommitSeq) -> bool {
        self.min_commit_seq <= commit_seq && commit_seq <= self.max_commit_seq
    }

    fn contains_page_one(&self) -> bool {
        // Page zero is invalid, so a minimum page number of one proves this pack
        // contains page one even when the remaining page summary is sparse.
        self.min_page_number == 1
    }

    /// Returns the pack's database identity.
    pub fn database_id(&self) -> &DatabaseId {
        &self.database_id
    }

    /// Returns the pack's generation.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Returns the pack role.
    pub const fn kind(&self) -> PackKindV1 {
        self.kind
    }

    /// Returns the first represented commit.
    pub const fn min_commit_seq(&self) -> CommitSeq {
        self.min_commit_seq
    }

    /// Returns the last represented commit.
    pub const fn max_commit_seq(&self) -> CommitSeq {
        self.max_commit_seq
    }

    /// Returns the content-addressed key.
    pub fn object_key(&self) -> &ObjectKey {
        &self.object_key
    }

    /// Returns the complete pack hash.
    pub const fn sha256(&self) -> Sha256Hash {
        self.sha256
    }

    /// Returns the authenticated range-verification root.
    pub const fn root_sha256(&self) -> Sha256Hash {
        self.root_sha256
    }

    /// Returns the complete object size.
    pub const fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    /// Returns the combined directory byte range.
    pub const fn index_range(&self) -> ByteRangeV1 {
        self.index_range
    }

    /// Returns the smallest represented page number.
    pub const fn min_page_number(&self) -> u32 {
        self.min_page_number
    }

    /// Returns the largest represented page number.
    pub const fn max_page_number(&self) -> u32 {
        self.max_page_number
    }

    /// Returns the number of represented page versions.
    pub const fn page_version_count(&self) -> u64 {
        self.page_version_count
    }
}

/// A direct locator for page one without first reading a pack index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PageLocatorV1 {
    pack_sha256: Sha256Hash,
    commit_seq: CommitSeq,
    chunk_range: ByteRangeV1,
    chunk_sha256: Sha256Hash,
    chunk_uncompressed_size: u32,
    page_offset: u32,
}

impl PageLocatorV1 {
    /// Creates a locator. Manifest validation supplies pack and page-size context.
    pub fn new(
        pack_sha256: Sha256Hash,
        commit_seq: CommitSeq,
        chunk_range: ByteRangeV1,
        chunk_sha256: Sha256Hash,
        chunk_uncompressed_size: u32,
        page_offset: u32,
    ) -> Result<Self> {
        if chunk_uncompressed_size > MAX_CHUNK_UNCOMPRESSED_BYTES_V1 {
            return Err(FormatError::PackLimitExceeded {
                resource: "decoded chunk",
                actual: u64::from(chunk_uncompressed_size),
                maximum: u64::from(MAX_CHUNK_UNCOMPRESSED_BYTES_V1),
            });
        }
        if chunk_range.length() > MAX_CHUNK_COMPRESSED_BYTES_V1 {
            return Err(FormatError::PackLimitExceeded {
                resource: "compressed chunk",
                actual: chunk_range.length(),
                maximum: MAX_CHUNK_COMPRESSED_BYTES_V1,
            });
        }
        if chunk_uncompressed_size == 0 || page_offset >= chunk_uncompressed_size {
            return Err(FormatError::InvalidPack {
                reason: "invalid page-one chunk bounds",
            });
        }
        Ok(Self {
            pack_sha256,
            commit_seq,
            chunk_range,
            chunk_sha256,
            chunk_uncompressed_size,
            page_offset,
        })
    }

    /// Returns the containing pack hash.
    pub const fn pack_sha256(&self) -> Sha256Hash {
        self.pack_sha256
    }

    /// Returns the commit that supplied this page version.
    pub const fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the compressed chunk range.
    pub const fn chunk_range(&self) -> ByteRangeV1 {
        self.chunk_range
    }

    /// Returns the compressed chunk hash.
    pub const fn chunk_sha256(&self) -> Sha256Hash {
        self.chunk_sha256
    }

    /// Returns the verified decoded chunk size.
    pub const fn chunk_uncompressed_size(&self) -> u32 {
        self.chunk_uncompressed_size
    }

    /// Returns page one's offset in the decoded chunk.
    pub const fn page_offset(&self) -> u32 {
        self.page_offset
    }
}

/// Inputs used to construct a validated v1 manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestV1Params {
    /// Database identity.
    pub database_id: DatabaseId,
    /// Database generation.
    pub generation: Generation,
    /// Manifest publication revision.
    pub revision: Revision,
    /// Latest commit visible through this manifest.
    pub commit_seq: CommitSeq,
    /// SQLite page size.
    pub page_size: u32,
    /// Latest database size in pages.
    pub database_size_pages: u32,
    /// Complete base snapshot.
    pub base_pack: PackRefV1,
    /// Delta packs in newest-first order.
    pub delta_packs: Vec<PackRefV1>,
    /// Direct locator for page one.
    pub page_one: PageLocatorV1,
}

/// The immutable database view named by a v1 HEAD document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ManifestV1 {
    format_version: u32,
    database_id: DatabaseId,
    generation: Generation,
    revision: Revision,
    commit_seq: CommitSeq,
    page_size: u32,
    database_size_pages: u32,
    base_pack: PackRefV1,
    delta_packs: Vec<PackRefV1>,
    page_one: PageLocatorV1,
}

impl ManifestV1 {
    /// Creates and validates a manifest.
    pub fn new(params: ManifestV1Params) -> Result<Self> {
        let manifest = Self {
            format_version: FORMAT_VERSION_V1,
            database_id: params.database_id,
            generation: params.generation,
            revision: params.revision,
            commit_seq: params.commit_seq,
            page_size: params.page_size,
            database_size_pages: params.database_size_pages,
            base_pack: params.base_pack,
            delta_packs: params.delta_packs,
            page_one: params.page_one,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Decodes a canonical v1 manifest.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let raw = decode_canonical::<ManifestV1Raw>(bytes, "manifest", MAX_MANIFEST_BYTES_V1)?;
        raw.try_into()
    }

    /// Encodes this manifest as deterministic compact JSON plus one newline.
    pub fn encode(&self) -> Result<EncodedMetadata> {
        self.validate()?;
        encode_canonical(self, "manifest", MAX_MANIFEST_BYTES_V1)
    }

    /// Returns the SHA-256 of the canonical encoded manifest.
    pub fn sha256(&self) -> Result<Sha256Hash> {
        Ok(self.encode()?.sha256())
    }

    /// Returns the content-addressed key for this manifest.
    pub fn object_key(&self) -> Result<ObjectKey> {
        Ok(ObjectKey::manifest(
            &self.database_id,
            self.generation,
            self.revision,
            self.sha256()?,
        ))
    }

    /// Revalidates all lineage, ordering, and bounds invariants.
    pub fn validate(&self) -> Result<()> {
        if self.format_version != FORMAT_VERSION_V1 {
            return Err(FormatError::UnsupportedVersion {
                kind: "manifest",
                found: u64::from(self.format_version),
                supported: FORMAT_VERSION_V1,
            });
        }
        validate_page_size(self.page_size)?;
        if self.database_size_pages == 0 {
            return Err(FormatError::InvalidDatabaseSize);
        }
        if self.delta_packs.len() > MAX_DELTA_PACKS_V1 {
            return Err(FormatError::TooManyDeltaPacks {
                actual: self.delta_packs.len(),
                maximum: MAX_DELTA_PACKS_V1,
            });
        }

        self.validate_pack(&self.base_pack, PackKindV1::Base, "base pack")?;
        for delta in &self.delta_packs {
            self.validate_pack(delta, PackKindV1::Delta, "delta pack")?;
        }

        for (index, delta) in self.delta_packs.iter().enumerate() {
            if delta.sha256 == self.base_pack.sha256
                || self.delta_packs[..index]
                    .iter()
                    .any(|earlier| earlier.sha256 == delta.sha256)
            {
                return Err(FormatError::InvalidPack {
                    reason: "manifest references the same pack more than once",
                });
            }
        }

        let mut previous_max = self.base_pack.max_commit_seq;
        for delta in self.delta_packs.iter().rev() {
            let expected_min = previous_max.checked_next()?;
            if delta.min_commit_seq != expected_min {
                return Err(FormatError::InvalidPack {
                    reason: "delta commit ranges must be contiguous and newest-first",
                });
            }
            previous_max = delta.max_commit_seq;
        }
        if previous_max != self.commit_seq {
            return Err(FormatError::LineageMismatch {
                field: "manifest commit sequence",
            });
        }

        let located_pack =
            self.pack(self.page_one.pack_sha256)
                .ok_or(FormatError::InvalidPack {
                    reason: "page-one locator references an unknown pack",
                })?;
        if !located_pack.contains_commit(self.page_one.commit_seq) {
            return Err(FormatError::LineageMismatch {
                field: "page-one commit sequence",
            });
        }
        self.page_one
            .chunk_range
            .validate_within(located_pack.size_bytes, "page-one chunk")?;
        if self.page_one.chunk_range.end() > located_pack.index_range.offset() {
            return Err(FormatError::InvalidRange {
                field: "page-one chunk",
            });
        }
        let page_end = u64::from(self.page_one.page_offset) + u64::from(self.page_size);
        if page_end > u64::from(self.page_one.chunk_uncompressed_size) {
            return Err(FormatError::InvalidRange {
                field: "page-one decoded bytes",
            });
        }
        let newest_page_one_pack = self
            .delta_packs
            .iter()
            .find(|pack| pack.contains_page_one())
            .unwrap_or(&self.base_pack);
        if located_pack.sha256 != newest_page_one_pack.sha256 {
            return Err(FormatError::InvalidPack {
                reason: "page-one locator must reference the newest pack containing page one",
            });
        }
        Ok(())
    }

    fn validate_pack(
        &self,
        pack: &PackRefV1,
        expected_kind: PackKindV1,
        lineage_field: &'static str,
    ) -> Result<()> {
        pack.validate()?;
        if pack.kind != expected_kind {
            return Err(FormatError::InvalidPack {
                reason: "pack kind does not match its manifest position",
            });
        }
        if pack.database_id != self.database_id {
            return Err(FormatError::LineageMismatch {
                field: lineage_field,
            });
        }
        if pack.generation != self.generation {
            return Err(FormatError::LineageMismatch {
                field: lineage_field,
            });
        }
        Ok(())
    }

    /// Finds a referenced pack by content hash.
    pub fn pack(&self, sha256: Sha256Hash) -> Option<&PackRefV1> {
        if self.base_pack.sha256 == sha256 {
            Some(&self.base_pack)
        } else {
            self.delta_packs.iter().find(|pack| pack.sha256 == sha256)
        }
    }

    /// Returns the format version.
    pub const fn format_version(&self) -> u32 {
        self.format_version
    }

    /// Returns the database identity.
    pub fn database_id(&self) -> &DatabaseId {
        &self.database_id
    }

    /// Returns the database generation.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Returns the publication revision.
    pub const fn revision(&self) -> Revision {
        self.revision
    }

    /// Returns the latest visible commit.
    pub const fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the SQLite page size.
    pub const fn page_size(&self) -> u32 {
        self.page_size
    }

    /// Returns the latest database size in pages.
    pub const fn database_size_pages(&self) -> u32 {
        self.database_size_pages
    }

    /// Returns the latest logical database size in bytes.
    pub const fn database_size_bytes(&self) -> u64 {
        self.page_size as u64 * self.database_size_pages as u64
    }

    /// Returns the complete base snapshot.
    pub fn base_pack(&self) -> &PackRefV1 {
        &self.base_pack
    }

    /// Returns delta packs in newest-first order.
    pub fn delta_packs(&self) -> &[PackRefV1] {
        &self.delta_packs
    }

    /// Returns the direct page-one locator.
    pub fn page_one(&self) -> &PageLocatorV1 {
        &self.page_one
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ByteRangeV1Raw {
    offset: u64,
    length: u64,
}

impl ByteRangeV1Raw {
    fn into_range(self, field: &'static str) -> Result<ByteRangeV1> {
        ByteRangeV1::new_named(self.offset, self.length, field)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PackRefV1Raw {
    database_id: String,
    generation: String,
    kind: PackKindV1,
    min_commit_seq: u64,
    max_commit_seq: u64,
    object_key: String,
    sha256: String,
    root_sha256: String,
    size_bytes: u64,
    index_range: ByteRangeV1Raw,
    min_page_number: u32,
    max_page_number: u32,
    page_version_count: u64,
}

impl TryFrom<PackRefV1Raw> for PackRefV1 {
    type Error = FormatError;

    fn try_from(raw: PackRefV1Raw) -> Result<Self> {
        Self::new(PackRefV1Params {
            database_id: DatabaseId::parse(raw.database_id)?,
            generation: Generation::parse(&raw.generation)?,
            kind: raw.kind,
            min_commit_seq: CommitSeq::new(raw.min_commit_seq),
            max_commit_seq: CommitSeq::new(raw.max_commit_seq),
            object_key: ObjectKey::parse(raw.object_key)?,
            sha256: Sha256Hash::parse(&raw.sha256)?,
            root_sha256: Sha256Hash::parse(&raw.root_sha256)?,
            size_bytes: raw.size_bytes,
            index_range: raw.index_range.into_range("pack index")?,
            min_page_number: raw.min_page_number,
            max_page_number: raw.max_page_number,
            page_version_count: raw.page_version_count,
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageLocatorV1Raw {
    pack_sha256: String,
    commit_seq: u64,
    chunk_range: ByteRangeV1Raw,
    chunk_sha256: String,
    chunk_uncompressed_size: u32,
    page_offset: u32,
}

impl TryFrom<PageLocatorV1Raw> for PageLocatorV1 {
    type Error = FormatError;

    fn try_from(raw: PageLocatorV1Raw) -> Result<Self> {
        Self::new(
            Sha256Hash::parse(&raw.pack_sha256)?,
            CommitSeq::new(raw.commit_seq),
            raw.chunk_range.into_range("page-one chunk")?,
            Sha256Hash::parse(&raw.chunk_sha256)?,
            raw.chunk_uncompressed_size,
            raw.page_offset,
        )
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestV1Raw {
    format_version: u64,
    database_id: String,
    generation: String,
    revision: u64,
    commit_seq: u64,
    page_size: u32,
    database_size_pages: u32,
    base_pack: PackRefV1Raw,
    delta_packs: Vec<PackRefV1Raw>,
    page_one: PageLocatorV1Raw,
}

impl TryFrom<ManifestV1Raw> for ManifestV1 {
    type Error = FormatError;

    fn try_from(raw: ManifestV1Raw) -> Result<Self> {
        if raw.format_version != u64::from(FORMAT_VERSION_V1) {
            return Err(FormatError::UnsupportedVersion {
                kind: "manifest",
                found: raw.format_version,
                supported: FORMAT_VERSION_V1,
            });
        }
        let delta_packs = raw
            .delta_packs
            .into_iter()
            .map(PackRefV1::try_from)
            .collect::<Result<Vec<_>>>()?;
        Self::new(ManifestV1Params {
            database_id: DatabaseId::parse(raw.database_id)?,
            generation: Generation::parse(&raw.generation)?,
            revision: Revision::new(raw.revision),
            commit_seq: CommitSeq::new(raw.commit_seq),
            page_size: raw.page_size,
            database_size_pages: raw.database_size_pages,
            base_pack: raw.base_pack.try_into()?,
            delta_packs,
            page_one: raw.page_one.try_into()?,
        })
    }
}
