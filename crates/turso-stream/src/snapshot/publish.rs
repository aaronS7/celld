use std::{
    fs::{File, Metadata},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

use bytes::Bytes;

use crate::{
    format::{
        encode_pack_v1, CommitSeq, DatabaseId, Generation, HeadV1, ManifestV1, ManifestV1Params,
        ObjectKey, PackCommitV1, PackKindV1, PackOptionsV1, PackPageV1, PackV1Params, Revision,
        MAX_PACK_UNCOMPRESSED_BYTES_V1, PACK_RECORD_HEADER_SIZE_V1,
    },
    remote::{ObjectVersion, RemoteStore},
};

use super::{Result, SnapshotError};

pub(super) const SQLITE_HEADER_BYTES: usize = 100;
const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

/// Identity and sequence values assigned to a new remote snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitialSnapshotParams {
    database_id: DatabaseId,
    generation: Generation,
    revision: Revision,
    commit_seq: CommitSeq,
    pack_options: PackOptionsV1,
}

impl InitialSnapshotParams {
    /// Starts a new lineage at revision and commit sequence one.
    pub fn new(database_id: DatabaseId, generation: Generation) -> Self {
        Self {
            database_id,
            generation,
            revision: Revision::new(1),
            commit_seq: CommitSeq::new(1),
            pack_options: PackOptionsV1::default(),
        }
    }

    /// Overrides the initial manifest revision for an imported lineage.
    pub const fn with_revision(mut self, revision: Revision) -> Self {
        self.revision = revision;
        self
    }

    /// Overrides the initial remote commit sequence for an imported lineage.
    pub const fn with_commit_seq(mut self, commit_seq: CommitSeq) -> Self {
        self.commit_seq = commit_seq;
        self
    }

    /// Selects the base-pack chunking policy.
    pub const fn with_pack_options(mut self, pack_options: PackOptionsV1) -> Self {
        self.pack_options = pack_options;
        self
    }
}

/// A fully validated snapshot ready for idempotent remote creates.
#[derive(Debug, Clone)]
pub struct PreparedInitialSnapshot {
    head: HeadV1,
    manifest: ManifestV1,
    pack_key: ObjectKey,
    pack_body: Bytes,
    manifest_body: Bytes,
    head_body: Bytes,
}

impl PreparedInitialSnapshot {
    /// Returns the initial mutable pointer.
    pub fn head(&self) -> &HeadV1 {
        &self.head
    }

    /// Returns the initial immutable manifest.
    pub fn manifest(&self) -> &ManifestV1 {
        &self.manifest
    }

    /// Returns the exact base-pack key.
    pub fn pack_key(&self) -> &ObjectKey {
        &self.pack_key
    }
}

/// Provider versions returned after the initial snapshot becomes visible.
#[derive(Debug, Clone)]
pub struct PublishedInitialSnapshot {
    head: HeadV1,
    manifest: ManifestV1,
    pack_version: ObjectVersion,
    manifest_version: ObjectVersion,
    head_version: ObjectVersion,
}

impl PublishedInitialSnapshot {
    /// Returns the published HEAD.
    pub fn head(&self) -> &HeadV1 {
        &self.head
    }

    /// Returns the published manifest.
    pub fn manifest(&self) -> &ManifestV1 {
        &self.manifest
    }

    /// Returns the provider version for the immutable base pack.
    pub fn pack_version(&self) -> &ObjectVersion {
        &self.pack_version
    }

    /// Returns the provider version for the immutable manifest.
    pub fn manifest_version(&self) -> &ObjectVersion {
        &self.manifest_version
    }

    /// Returns the provider version for the newly visible HEAD.
    pub fn head_version(&self) -> &ObjectVersion {
        &self.head_version
    }
}

/// Reads and encodes a checkpointed, quiescent local database image.
///
/// Preparation is synchronous so hosts can place file I/O and pack encoding on
/// their own blocking executor. Nonempty WAL or rollback journals are rejected.
/// V1 stores one complete base pack, so decoded page records must fit
/// [`MAX_PACK_UNCOMPRESSED_BYTES_V1`].
pub fn prepare_initial_snapshot(
    source_path: impl AsRef<Path>,
    params: InitialSnapshotParams,
) -> Result<PreparedInitialSnapshot> {
    let source_path = source_path.as_ref();
    let image = StableImage::read(source_path)?;
    let commit = PackCommitV1::new(params.commit_seq, image.page_count, image.pages)?;
    let pack = encode_pack_v1(PackV1Params {
        database_id: params.database_id.clone(),
        generation: params.generation,
        kind: PackKindV1::Base,
        page_size: image.page_size,
        commits: vec![commit],
        options: params.pack_options,
    })?;
    let pack_reference = pack.pack_ref()?;
    let page_one = pack.page_one_locator()?;
    let pack_key = pack_reference.object_key().clone();
    let manifest = ManifestV1::new(ManifestV1Params {
        database_id: params.database_id,
        generation: params.generation,
        revision: params.revision,
        commit_seq: params.commit_seq,
        page_size: image.page_size,
        database_size_pages: image.page_count,
        base_pack: pack_reference,
        delta_packs: Vec::new(),
        page_one,
    })?;
    let head = HeadV1::for_manifest(&manifest)?;
    let manifest_body = Bytes::from(manifest.encode()?.into_parts().0);
    let head_body = Bytes::from(head.encode()?.into_parts().0);

    Ok(PreparedInitialSnapshot {
        head,
        manifest,
        pack_key,
        pack_body: Bytes::from(pack.into_bytes()),
        manifest_body,
        head_body,
    })
}

/// Creates pack, manifest, then HEAD; only the final create makes the database visible.
pub async fn publish_initial_snapshot<S: RemoteStore + ?Sized>(
    store: &S,
    snapshot: &PreparedInitialSnapshot,
) -> Result<PublishedInitialSnapshot> {
    let pack_version = store
        .create(&snapshot.pack_key, snapshot.pack_body.clone().into())
        .await?;
    let manifest_version = store
        .create(
            snapshot.head.manifest_key(),
            snapshot.manifest_body.clone().into(),
        )
        .await?;
    let head_version = store
        .create(
            &ObjectKey::head(snapshot.head.database_id()),
            snapshot.head_body.clone().into(),
        )
        .await?;

    Ok(PublishedInitialSnapshot {
        head: snapshot.head.clone(),
        manifest: snapshot.manifest.clone(),
        pack_version,
        manifest_version,
        head_version,
    })
}

struct StableImage {
    page_size: u32,
    page_count: u32,
    pages: Vec<PackPageV1>,
}

impl StableImage {
    fn read(path: &Path) -> Result<Self> {
        ensure_no_sidecars(path)?;
        let mut file =
            File::open(path).map_err(|source| SnapshotError::io("open", path, source))?;
        let before = file
            .metadata()
            .map_err(|source| SnapshotError::io("inspect", path, source))?;
        if before.len() < SQLITE_HEADER_BYTES as u64 {
            return Err(SnapshotError::InvalidDatabaseImage {
                reason: "file is shorter than the SQLite header",
            });
        }

        let mut header = [0; SQLITE_HEADER_BYTES];
        file.read_exact(&mut header)
            .map_err(|source| SnapshotError::io("read header", path, source))?;
        let (page_size, page_count) = validate_sqlite_image(&header, before.len())?;
        validate_pack_capacity(page_size, page_count)?;

        file.seek(SeekFrom::Start(0))
            .map_err(|source| SnapshotError::io("rewind", path, source))?;
        let mut pages = Vec::with_capacity(page_count as usize);
        for page_number in 1..=page_count {
            let mut page = vec![0; page_size as usize];
            file.read_exact(&mut page)
                .map_err(|source| SnapshotError::io("read page", path, source))?;
            pages.push(PackPageV1::snapshot(page_number, page)?);
        }

        let after = file
            .metadata()
            .map_err(|source| SnapshotError::io("reinspect", path, source))?;
        file.seek(SeekFrom::Start(0))
            .map_err(|source| SnapshotError::io("rewind", path, source))?;
        let mut final_header = [0; SQLITE_HEADER_BYTES];
        file.read_exact(&mut final_header)
            .map_err(|source| SnapshotError::io("reread header", path, source))?;
        ensure_no_sidecars(path)?;
        if metadata_changed(&before, &after) || header != final_header {
            return Err(SnapshotError::SourceChanged);
        }

        Ok(Self {
            page_size,
            page_count,
            pages,
        })
    }
}

pub(super) fn validate_sqlite_image(
    header: &[u8; SQLITE_HEADER_BYTES],
    length: u64,
) -> Result<(u32, u32)> {
    if &header[..SQLITE_MAGIC.len()] != SQLITE_MAGIC {
        return Err(SnapshotError::InvalidDatabaseImage {
            reason: "SQLite header magic is missing",
        });
    }
    if !(1..=2).contains(&header[18]) || !(1..=2).contains(&header[19]) {
        return Err(SnapshotError::InvalidDatabaseImage {
            reason: "SQLite read/write format is invalid",
        });
    }

    let encoded_page_size = u16::from_be_bytes([header[16], header[17]]);
    let page_size = if encoded_page_size == 1 {
        65_536
    } else {
        u32::from(encoded_page_size)
    };
    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(SnapshotError::InvalidDatabaseImage {
            reason: "SQLite page size is invalid",
        });
    }
    if !length.is_multiple_of(u64::from(page_size)) {
        return Err(SnapshotError::InvalidDatabaseImage {
            reason: "file length is not page aligned",
        });
    }
    let page_count = u32::try_from(length / u64::from(page_size)).map_err(|_| {
        SnapshotError::InvalidDatabaseImage {
            reason: "database has more pages than the v1 format can address",
        }
    })?;
    if page_count == 0 {
        return Err(SnapshotError::InvalidDatabaseImage {
            reason: "database has no pages",
        });
    }

    let change_counter = u32::from_be_bytes(header[24..28].try_into().unwrap());
    let header_page_count = u32::from_be_bytes(header[28..32].try_into().unwrap());
    let version_valid_for = u32::from_be_bytes(header[92..96].try_into().unwrap());
    if change_counter == version_valid_for
        && header_page_count != 0
        && header_page_count != page_count
    {
        return Err(SnapshotError::InvalidDatabaseImage {
            reason: "SQLite header size disagrees with the file length",
        });
    }
    Ok((page_size, page_count))
}

fn validate_pack_capacity(page_size: u32, page_count: u32) -> Result<()> {
    let record_size = u64::from(page_size) + PACK_RECORD_HEADER_SIZE_V1 as u64;
    let decoded_size = record_size.checked_mul(u64::from(page_count)).ok_or(
        crate::format::FormatError::PackLimitExceeded {
            resource: "decoded pack",
            actual: u64::MAX,
            maximum: MAX_PACK_UNCOMPRESSED_BYTES_V1,
        },
    )?;
    if decoded_size > MAX_PACK_UNCOMPRESSED_BYTES_V1 {
        return Err(crate::format::FormatError::PackLimitExceeded {
            resource: "decoded pack",
            actual: decoded_size,
            maximum: MAX_PACK_UNCOMPRESSED_BYTES_V1,
        }
        .into());
    }
    Ok(())
}

fn metadata_changed(before: &Metadata, after: &Metadata) -> bool {
    before.len() != after.len()
        || matches!((before.modified(), after.modified()), (Ok(left), Ok(right)) if left != right)
}

fn ensure_no_sidecars(database_path: &Path) -> Result<()> {
    for suffix in ["-wal", "-journal"] {
        let mut sidecar = database_path.as_os_str().to_os_string();
        sidecar.push(suffix);
        let sidecar = PathBuf::from(sidecar);
        match std::fs::metadata(&sidecar) {
            Ok(metadata) if metadata.len() != 0 => {
                return Err(SnapshotError::UncheckpointedSidecar { path: sidecar });
            }
            Ok(_) => {}
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => return Err(SnapshotError::io("inspect sidecar", sidecar, source)),
        }
    }
    Ok(())
}
