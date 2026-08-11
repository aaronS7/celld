use std::path::{Path, PathBuf};

use tempfile::{Builder, TempPath};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::{
    format::{
        decode_pack_v1_for_ref, DatabaseId, DecodedPackV1, Generation, HeadV1, ManifestV1,
        ObjectKey, PackKindV1, PackRefV1, Sha256Hash,
    },
    remote::RemoteStore,
};

use super::{publish::validate_sqlite_image, publish::SQLITE_HEADER_BYTES, Result, SnapshotError};

const RESTORE_IO_BATCH_BYTES: usize = 1024 * 1024;

/// Expected lineage for one exact-key restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreRequestV1 {
    database_id: DatabaseId,
    generation: Generation,
    expected_page_size: Option<u32>,
}

impl RestoreRequestV1 {
    /// Pins a database identity and generation.
    pub fn new(database_id: DatabaseId, generation: Generation) -> Self {
        Self {
            database_id,
            generation,
            expected_page_size: None,
        }
    }

    /// Requires the manifest to use this SQLite page size.
    pub const fn with_expected_page_size(mut self, page_size: u32) -> Self {
        self.expected_page_size = Some(page_size);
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
}

/// A pinned HEAD and authenticated manifest with an exact pack-key sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestorePlanV1 {
    head: HeadV1,
    manifest: ManifestV1,
}

impl RestorePlanV1 {
    /// Returns the pinned HEAD.
    pub fn head(&self) -> &HeadV1 {
        &self.head
    }

    /// Returns the authenticated manifest.
    pub fn manifest(&self) -> &ManifestV1 {
        &self.manifest
    }

    /// Returns exact immutable pack references in application order.
    pub fn packs(&self) -> impl Iterator<Item = &PackRefV1> {
        std::iter::once(self.manifest.base_pack()).chain(self.manifest.delta_packs().iter().rev())
    }
}

/// Pins HEAD and its content-addressed manifest without listing remote objects.
pub async fn load_restore_plan<S: RemoteStore + ?Sized>(
    store: &S,
    request: &RestoreRequestV1,
) -> Result<RestorePlanV1> {
    let head_key = ObjectKey::head(&request.database_id);
    let head_object = store.get(&head_key).await?;
    let head = HeadV1::decode(head_object.body())?;
    if head.database_id() != &request.database_id {
        return Err(SnapshotError::RestoreIdentityMismatch {
            field: "database ID",
        });
    }
    if head.generation() != request.generation {
        return Err(SnapshotError::RestoreIdentityMismatch {
            field: "generation",
        });
    }

    let manifest_object = store.get(head.manifest_key()).await?;
    let manifest = head.decode_manifest(manifest_object.body())?;
    if request
        .expected_page_size
        .is_some_and(|expected| expected != manifest.page_size())
    {
        return Err(SnapshotError::RestoreIdentityMismatch { field: "page size" });
    }
    Ok(RestorePlanV1 { head, manifest })
}

/// Fully materializes a pinned plan, verifies it, fsyncs, then atomically exposes it.
pub async fn restore_snapshot<S: RemoteStore + ?Sized>(
    store: &S,
    plan: &RestorePlanV1,
    destination: impl AsRef<Path>,
) -> Result<()> {
    let destination = destination.as_ref().to_path_buf();
    ensure_destination_absent(&destination).await?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    tokio::fs::create_dir_all(&parent)
        .await
        .map_err(|source| SnapshotError::io("create parent directory", &parent, source))?;

    let temp_parent = parent.clone();
    let temp_prefix = destination
        .file_name()
        .and_then(|name| name.to_str())
        .map(|name| format!(".{name}."))
        .unwrap_or_else(|| ".turso-stream.".to_owned());
    let (file, temp_path) = tokio::task::spawn_blocking(move || {
        Builder::new()
            .prefix(&temp_prefix)
            .suffix(".tmp")
            .tempfile_in(&temp_parent)
            .map(tempfile::NamedTempFile::into_parts)
            .map_err(|source| SnapshotError::io("create temp file", temp_parent, source))
    })
    .await??;
    let temp_name = temp_path.to_path_buf();
    let mut output = tokio::fs::File::from_std(file);
    let mut expected_pages: Vec<Option<Sha256Hash>> = Vec::new();
    let mut cursor = 0u64;

    for reference in plan.packs() {
        let object = store.get(reference.object_key()).await?;
        let bytes = object.into_parts().0;
        let owned_reference = reference.clone();
        let decoded =
            tokio::task::spawn_blocking(move || decode_pack_v1_for_ref(&owned_reference, &bytes))
                .await??;
        validate_pack_lineage(&decoded, reference.kind(), plan.manifest())?;
        apply_pack(
            &mut output,
            &mut cursor,
            &mut expected_pages,
            &decoded,
            plan.manifest().page_size(),
            &temp_name,
        )
        .await?;
    }

    if expected_pages.len() != plan.manifest().database_size_pages() as usize {
        return Err(SnapshotError::InvalidRestorePlan {
            reason: "final database size does not match the manifest",
        });
    }
    if let Some(index) = expected_pages.iter().position(Option::is_none) {
        return Err(SnapshotError::MissingPage {
            page_number: index as u32 + 1,
        });
    }

    output
        .set_len(plan.manifest().database_size_bytes())
        .await
        .map_err(|source| SnapshotError::io("set temp file length", &temp_name, source))?;
    output
        .sync_all()
        .await
        .map_err(|source| SnapshotError::io("fsync temp file", &temp_name, source))?;
    verify_temp_file(
        &mut output,
        &expected_pages,
        plan.manifest().page_size(),
        &temp_name,
    )
    .await?;
    drop(output);

    persist_temp(temp_path, destination.clone()).await?;
    sync_parent(parent).await?;
    Ok(())
}

async fn ensure_destination_absent(destination: &Path) -> Result<()> {
    match tokio::fs::metadata(destination).await {
        Ok(_) => Err(SnapshotError::DestinationExists {
            path: destination.to_path_buf(),
        }),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(SnapshotError::io(
            "inspect destination",
            destination,
            source,
        )),
    }
}

fn validate_pack_lineage(
    pack: &DecodedPackV1,
    expected_kind: PackKindV1,
    manifest: &ManifestV1,
) -> Result<()> {
    let header = pack.header();
    if header.database_id() != manifest.database_id() {
        return Err(SnapshotError::RestoreIdentityMismatch {
            field: "pack database ID",
        });
    }
    if header.generation() != manifest.generation() {
        return Err(SnapshotError::RestoreIdentityMismatch {
            field: "pack generation",
        });
    }
    if header.kind() != expected_kind {
        return Err(SnapshotError::RestoreIdentityMismatch { field: "pack role" });
    }
    if header.page_size() != manifest.page_size() {
        return Err(SnapshotError::RestoreIdentityMismatch {
            field: "pack page size",
        });
    }
    Ok(())
}

async fn apply_pack(
    output: &mut tokio::fs::File,
    cursor: &mut u64,
    expected_pages: &mut Vec<Option<Sha256Hash>>,
    pack: &DecodedPackV1,
    page_size: u32,
    temp_path: &Path,
) -> Result<()> {
    let maximum_reachable_size = expected_pages
        .len()
        .saturating_add(pack.index().page_versions().len());
    for commit in pack.commits() {
        let new_size = commit.database_size_pages() as usize;
        if new_size > maximum_reachable_size {
            return Err(SnapshotError::MissingPage {
                page_number: expected_pages.len() as u32 + 1,
            });
        }
        expected_pages.resize(new_size, None);
        let mut batch = Vec::with_capacity(RESTORE_IO_BATCH_BYTES);
        let mut batch_start = None;

        for page in commit.stored_pages() {
            let page_number = page.page_number();
            if page_number == 0 || page_number as usize > new_size {
                return Err(SnapshotError::InvalidRestorePlan {
                    reason: "pack contains a page beyond its committed database size",
                });
            }
            let offset = u64::from(page_number - 1) * u64::from(page_size);
            let contiguous = batch_start.is_none_or(|start| start + batch.len() as u64 == offset);
            if !contiguous || batch.len() + page.bytes().len() > RESTORE_IO_BATCH_BYTES {
                flush_batch(output, cursor, batch_start, &batch, temp_path).await?;
                batch.clear();
                batch_start = Some(offset);
            } else if batch_start.is_none() {
                batch_start = Some(offset);
            }
            batch.extend_from_slice(page.bytes());
            expected_pages[page_number as usize - 1] = Some(Sha256Hash::digest(page.bytes()));
        }
        flush_batch(output, cursor, batch_start, &batch, temp_path).await?;

        let length = u64::from(commit.database_size_pages()) * u64::from(page_size);
        output
            .set_len(length)
            .await
            .map_err(|source| SnapshotError::io("truncate temp file", temp_path, source))?;
    }
    Ok(())
}

async fn flush_batch(
    output: &mut tokio::fs::File,
    cursor: &mut u64,
    start: Option<u64>,
    bytes: &[u8],
    temp_path: &Path,
) -> Result<()> {
    let Some(start) = start else {
        return Ok(());
    };
    if *cursor != start {
        output
            .seek(std::io::SeekFrom::Start(start))
            .await
            .map_err(|source| SnapshotError::io("seek temp file", temp_path, source))?;
    }
    output
        .write_all(bytes)
        .await
        .map_err(|source| SnapshotError::io("write temp pages", temp_path, source))?;
    *cursor = start + bytes.len() as u64;
    Ok(())
}

async fn verify_temp_file(
    output: &mut tokio::fs::File,
    expected_pages: &[Option<Sha256Hash>],
    page_size: u32,
    temp_path: &Path,
) -> Result<()> {
    output
        .seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|source| SnapshotError::io("rewind temp file", temp_path, source))?;
    let page_size = page_size as usize;
    let pages_per_batch = (RESTORE_IO_BATCH_BYTES / page_size).max(1);
    let mut batch = vec![0; pages_per_batch * page_size];
    let mut index = 0;
    while index < expected_pages.len() {
        let page_count = pages_per_batch.min(expected_pages.len() - index);
        let bytes = &mut batch[..page_count * page_size];
        output
            .read_exact(bytes)
            .await
            .map_err(|source| SnapshotError::io("verify temp pages", temp_path, source))?;
        for (local_index, page) in bytes.chunks_exact(page_size).enumerate() {
            let page_index = index + local_index;
            let expected =
                expected_pages[page_index].expect("missing pages are rejected before verification");
            if Sha256Hash::digest(page) != expected {
                return Err(SnapshotError::RestoredPageMismatch {
                    page_number: page_index as u32 + 1,
                });
            }
        }
        if index == 0 {
            let header: &[u8; SQLITE_HEADER_BYTES] = bytes[..SQLITE_HEADER_BYTES]
                .try_into()
                .expect("SQLite pages are at least 512 bytes");
            let (header_page_size, header_page_count) =
                validate_sqlite_image(header, page_size as u64 * expected_pages.len() as u64)?;
            if header_page_size as usize != page_size
                || header_page_count as usize != expected_pages.len()
            {
                return Err(SnapshotError::RestoreIdentityMismatch {
                    field: "restored SQLite header",
                });
            }
        }
        index += page_count;
    }
    Ok(())
}

async fn persist_temp(temp_path: TempPath, destination: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        temp_path.persist_noclobber(&destination).map_err(|error| {
            if error.error.kind() == std::io::ErrorKind::AlreadyExists {
                SnapshotError::DestinationExists { path: destination }
            } else {
                SnapshotError::io("atomically rename temp file", destination, error.error)
            }
        })
    })
    .await??;
    Ok(())
}

async fn sync_parent(parent: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let directory = std::fs::File::open(&parent)
            .map_err(|source| SnapshotError::io("open parent directory", &parent, source))?;
        directory
            .sync_all()
            .map_err(|source| SnapshotError::io("fsync parent directory", parent, source))
    })
    .await??;
    Ok(())
}
