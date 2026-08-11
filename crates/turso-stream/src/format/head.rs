use serde::{Deserialize, Serialize};

use super::{
    decode_canonical, encode_canonical, CommitSeq, DatabaseId, EncodedMetadata, FormatError,
    Generation, ManifestV1, ObjectKey, Result, Revision, Sha256Hash, FORMAT_VERSION_V1,
    MAX_HEAD_BYTES_V1,
};

/// The small mutable pointer that selects one immutable manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HeadV1 {
    format_version: u32,
    database_id: DatabaseId,
    generation: Generation,
    revision: Revision,
    commit_seq: CommitSeq,
    manifest_key: ObjectKey,
    manifest_sha256: Sha256Hash,
}

impl HeadV1 {
    /// Builds a HEAD document that exactly names the supplied manifest.
    pub fn for_manifest(manifest: &ManifestV1) -> Result<Self> {
        manifest.validate()?;
        let encoded = manifest.encode()?;
        let manifest_sha256 = encoded.sha256();
        let head = Self {
            format_version: FORMAT_VERSION_V1,
            database_id: manifest.database_id().clone(),
            generation: manifest.generation(),
            revision: manifest.revision(),
            commit_seq: manifest.commit_seq(),
            manifest_key: ObjectKey::manifest(
                manifest.database_id(),
                manifest.generation(),
                manifest.revision(),
                manifest_sha256,
            ),
            manifest_sha256,
        };
        head.validate()?;
        Ok(head)
    }

    /// Decodes a canonical v1 HEAD document.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let raw = decode_canonical::<HeadV1Raw>(bytes, "HEAD", MAX_HEAD_BYTES_V1)?;
        raw.try_into()
    }

    /// Encodes this HEAD as deterministic compact JSON plus one newline.
    pub fn encode(&self) -> Result<EncodedMetadata> {
        self.validate()?;
        encode_canonical(self, "HEAD", MAX_HEAD_BYTES_V1)
    }

    /// Decodes and verifies fetched manifest bytes against this HEAD.
    pub fn decode_manifest(&self, bytes: &[u8]) -> Result<ManifestV1> {
        self.validate()?;
        if Sha256Hash::digest(bytes) != self.manifest_sha256 {
            return Err(FormatError::HashMismatch { object: "manifest" });
        }
        let manifest = ManifestV1::decode(bytes)?;
        self.validate_manifest_lineage(&manifest)?;
        Ok(manifest)
    }

    /// Verifies an already-decoded manifest against this HEAD.
    pub fn validate_manifest(&self, manifest: &ManifestV1) -> Result<()> {
        self.validate()?;
        manifest.validate()?;
        self.validate_manifest_lineage(manifest)?;
        if manifest.encode()?.sha256() != self.manifest_sha256 {
            return Err(FormatError::HashMismatch { object: "manifest" });
        }
        Ok(())
    }

    /// Revalidates the pointer's version and content-addressed key.
    pub fn validate(&self) -> Result<()> {
        if self.format_version != FORMAT_VERSION_V1 {
            return Err(FormatError::UnsupportedVersion {
                kind: "HEAD",
                found: u64::from(self.format_version),
                supported: FORMAT_VERSION_V1,
            });
        }
        let expected_key = ObjectKey::manifest(
            &self.database_id,
            self.generation,
            self.revision,
            self.manifest_sha256,
        );
        if self.manifest_key != expected_key {
            return Err(FormatError::ObjectKeyMismatch { object: "manifest" });
        }
        Ok(())
    }

    fn validate_manifest_lineage(&self, manifest: &ManifestV1) -> Result<()> {
        if self.database_id != *manifest.database_id() {
            return Err(FormatError::LineageMismatch {
                field: "HEAD database ID",
            });
        }
        if self.generation != manifest.generation() {
            return Err(FormatError::LineageMismatch {
                field: "HEAD generation",
            });
        }
        if self.revision != manifest.revision() {
            return Err(FormatError::LineageMismatch {
                field: "HEAD revision",
            });
        }
        if self.commit_seq != manifest.commit_seq() {
            return Err(FormatError::LineageMismatch {
                field: "HEAD commit sequence",
            });
        }
        Ok(())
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

    /// Returns the selected manifest revision.
    pub const fn revision(&self) -> Revision {
        self.revision
    }

    /// Returns the latest visible commit.
    pub const fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    /// Returns the exact manifest object key.
    pub fn manifest_key(&self) -> &ObjectKey {
        &self.manifest_key
    }

    /// Returns the expected canonical manifest hash.
    pub const fn manifest_sha256(&self) -> Sha256Hash {
        self.manifest_sha256
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeadV1Raw {
    format_version: u64,
    database_id: String,
    generation: String,
    revision: u64,
    commit_seq: u64,
    manifest_key: String,
    manifest_sha256: String,
}

impl TryFrom<HeadV1Raw> for HeadV1 {
    type Error = FormatError;

    fn try_from(raw: HeadV1Raw) -> Result<Self> {
        if raw.format_version != u64::from(FORMAT_VERSION_V1) {
            return Err(FormatError::UnsupportedVersion {
                kind: "HEAD",
                found: raw.format_version,
                supported: FORMAT_VERSION_V1,
            });
        }
        let head = Self {
            format_version: FORMAT_VERSION_V1,
            database_id: DatabaseId::parse(raw.database_id)?,
            generation: Generation::parse(&raw.generation)?,
            revision: Revision::new(raw.revision),
            commit_seq: CommitSeq::new(raw.commit_seq),
            manifest_key: ObjectKey::parse(raw.manifest_key)?,
            manifest_sha256: Sha256Hash::parse(&raw.manifest_sha256)?,
        };
        head.validate()?;
        Ok(head)
    }
}
